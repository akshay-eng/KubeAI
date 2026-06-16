const express = require('express');
const router = express.Router();
const axios = require('axios');
const Alert = require('../models/Alert');
const { protect } = require('../middleware/auth');

// ─── In-memory cache for timeline-grouped results ─────────────────────────────
// Stale-while-revalidate: serve stale data instantly, rebuild in background.
const timelineGroupedCache = new Map(); // key → { data, expiresAt, stale }
const inflightQueries     = new Map(); // key → Promise (request coalescing)
const TIMELINE_CACHE_TTL  = 5 * 60 * 1000; // 5 minutes
const getTimelineGroupedCacheKey = (userId, hours, clusterId) =>
  `${userId}:${hours}:${clusterId || '_'}`;

// Mark stale instead of deleting — next request gets instant stale response
const invalidateTimelineGroupedCache = (userId) => {
  for (const [key, entry] of timelineGroupedCache.entries()) {
    if (key.startsWith(userId + ':')) entry.stale = true;
  }
};
router.invalidateTimelineGroupedCache = invalidateTimelineGroupedCache;

// Core query — extracted so endpoint and background warmer share the same code
async function runTimelineGroupedQuery(matchStage, parsedHours) {
  // Metadata-only aggregation (~20ms). No $push — NodePort can't handle
  // transferring 1900+ embedded docs without 30s+ latency.
  // Frontend synthesizes occurrence dots from firstSeen/lastSeen/count.
  const groups = await Alert.aggregate([
    { $match: matchStage },
    {
      $group: {
        _id:        '$alertname',
        name:       { $first: '$alertname' },
        severity:   { $first: '$severity' },
        clusterId:  { $first: '$clusterId' },
        clusterName:{ $first: '$clusterName' },
        namespace:  { $first: '$namespace' },
        count:      { $sum: 1 },
        firstSeen:  { $min: '$receivedAt' },
        lastSeen:   { $max: '$receivedAt' },
        status: {
          $max: { $cond: [{ $eq: ['$status', 'firing'] }, 'z_firing', 'resolved'] }
        },
        message:     { $first: '$message' },
        description: { $first: '$description' },
        summary:     { $first: '$summary' },
        pod:         { $first: '$pod' },
        resolvedCount: { $sum: { $cond: [{ $eq: ['$status', 'resolved'] }, 1, 0] } },
      }
    },
    { $addFields: { status: { $cond: [{ $eq: ['$status', 'z_firing'] }, 'firing', 'resolved'] } } },
    { $sort: { status: -1, lastSeen: -1 } }
  ]);

  return {
    success: true,
    groups,
    timeRange: {
      hours: parsedHours,
      since: parsedHours > 0 ? new Date(Date.now() - parsedHours * 3_600_000) : null,
      until: new Date()
    }
  };
}

// Called by server.js after saving a new alert — proactively rebuilds cache
const warmTimelineGroupedCache = (userId) => {
  const hours = 48;
  const cacheKey = getTimelineGroupedCacheKey(userId, hours, undefined);
  if (inflightQueries.has(cacheKey)) return; // already rebuilding
  const matchStage = { userId, receivedAt: { $gte: new Date(Date.now() - hours * 3_600_000).toISOString() } };
  const promise = runTimelineGroupedQuery(matchStage, hours)
    .then(data => {
      timelineGroupedCache.set(cacheKey, { data, expiresAt: Date.now() + TIMELINE_CACHE_TTL, stale: false });
      return data; // important: return so coalesced awaits get the result
    })
    .catch(() => null)
    .finally(() => inflightQueries.delete(cacheKey));
  inflightQueries.set(cacheKey, promise);
};
router.warmTimelineGroupedCache = warmTimelineGroupedCache;

/**
 * GET /api/alerts/all
 * Fetch ALL alerts with pagination and caching for infinite scroll
 *
 * This endpoint is optimized for loading all alerts sequentially:
 * - Uses in-memory caching to avoid repeated DB queries
 * - Returns 50 alerts per page by default
 * - Supports filter parameters (clusterId, severity, status)
 * - Cache invalidates after 5 minutes or when new alerts arrive
 *
 * Query params:
 * - skip: Number of alerts to skip (default: 0)
 * - limit: Max alerts to return (default: 50, max: 100)
 * - clusterId: Filter by cluster
 * - severity: Filter by severity
 * - status: Filter by status
 * - forceRefresh: Set to 'true' to bypass cache
 */
router.get('/all', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { skip = 0, limit = 50, clusterId, severity, status } = req.query;

    const parsedSkip = parseInt(skip) || 0;
    const parsedLimit = Math.min(parseInt(limit) || 50, 100);

    // Read from in-memory buffer OR MongoDB as fallback
    let allAlerts = req.app.locals.alertBuffer.get(userId) || [];

    // FALLBACK: If buffer is empty, read from MongoDB
    if (allAlerts.length === 0) {
      console.log(`[ALERTS] Buffer empty, reading from MongoDB for user ${userId}`);
      const query = { userId };
      if (clusterId) query.clusterId = clusterId;
      if (severity) query.severity = severity;
      if (status) query.status = status;

      let dbAlerts = [];
      let totalCount = 0;
      try {
        dbAlerts = await Alert.find(query)
          .sort({ createdAt: -1 })
          .skip(parsedSkip)
          .limit(parsedLimit)
          .maxTimeMS(30000)
          .lean();
        totalCount = dbAlerts.length < parsedLimit ? parsedSkip + dbAlerts.length : await Alert.countDocuments(query).maxTimeMS(15000);
      } catch (dbErr) {
        console.warn(`[ALERTS] MongoDB query timed out for /all: ${dbErr.message}`);
      }

      // Transform MongoDB alerts to match buffer format
      allAlerts = dbAlerts.map(a => ({
        clusterId: a.clusterId,
        severity: a.severity,
        alertname: a.alertname,
        namespace: a.namespace,
        pod: a.pod,
        node: a.node,
        message: a.message,
        labels: a.labels,
        annotations: a.annotations,
        startsAt: a.startsAt,
        endsAt: a.endsAt,
        status: a.status,
        receivedAt: a.receivedAt
      }));

      const paginatedAlerts = allAlerts;

      console.log(`[ALERTS] Returning ${paginatedAlerts.length}/${totalCount} MongoDB alerts for user ${userId}`);

      return res.json({
        success: true,
        alerts: paginatedAlerts,
        pagination: {
          total: totalCount,
          limit: parsedLimit,
          skip: parsedSkip,
          hasMore: (parsedSkip + paginatedAlerts.length) < totalCount
        }
      });
    }

    // Apply filters to buffered alerts
    if (clusterId) allAlerts = allAlerts.filter(a => a.clusterId === clusterId);
    if (severity) allAlerts = allAlerts.filter(a => a.severity === severity);
    if (status) allAlerts = allAlerts.filter(a => a.status === status);

    const totalCount = allAlerts.length;
    const paginatedAlerts = allAlerts.slice(parsedSkip, parsedSkip + parsedLimit);

    console.log(`[ALERTS] Returning ${paginatedAlerts.length}/${totalCount} buffered alerts for user ${userId}`);

    res.json({
      success: true,
      alerts: paginatedAlerts,
      pagination: {
        total: totalCount,
        limit: parsedLimit,
        skip: parsedSkip,
        hasMore: (parsedSkip + paginatedAlerts.length) < totalCount
      }
    });

  } catch (error) {
    console.error('[ERROR] Failed to fetch all alerts:', error);
    res.status(500).json({ success: false, error: 'Failed to fetch alerts', message: error.message });
  }
});

/**
 * POST /api/alerts/cache/invalidate
 * Manually invalidate cache for a user
 * Useful when new alerts arrive via Socket.IO
 */
router.post('/cache/invalidate', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();

    // Remove all cache entries for this user
    const keysToDelete = [];
    for (const key of alertCache.keys()) {
      if (key.startsWith(userId)) {
        keysToDelete.push(key);
      }
    }

    keysToDelete.forEach(key => alertCache.delete(key));

    console.log(`[CACHE INVALIDATED] Cleared ${keysToDelete.length} cache entries for user ${userId}`);

    res.json({
      success: true,
      message: 'Cache invalidated',
      entriesCleared: keysToDelete.length
    });

  } catch (error) {
    console.error('[ERROR] Failed to invalidate cache:', error);
    res.status(500).json({
      success: false,
      error: 'Failed to invalidate cache',
      message: error.message
    });
  }
});

/**
 * GET /api/alerts/recent
 * Fetch recent alerts with pagination
 *
 * Query params:
 * - hours: Number of hours to look back (default: 48)
 * - limit: Max alerts to return (default: 100, max: 500)
 * - skip: Number of alerts to skip for pagination (default: 0)
 * - clusterId: Filter by cluster
 * - severity: Filter by severity
 * - status: Filter by status (default: all)
 */
router.get('/recent', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { hours = 48, limit = 100, skip = 0, clusterId, severity, status } = req.query;

    const parsedLimit = Math.min(parseInt(limit) || 100, 500);
    const parsedSkip = parseInt(skip) || 0;
    const parsedHours = hours !== undefined ? parseInt(hours) : 48;

    // Read from in-memory buffer
    let allAlerts = req.app.locals.alertBuffer.get(userId) || [];

    // FALLBACK: If buffer is empty, read from MongoDB
    if (allAlerts.length === 0) {
      console.log(`[ALERTS] Buffer empty, reading from MongoDB for user ${userId} (hours=${parsedHours})`);
      const query = { userId };

      // Use createdAt (proper Date field) for time filtering
      if (parsedHours > 0) {
        query.createdAt = { $gte: new Date(Date.now() - parsedHours * 60 * 60 * 1000) };
      }
      if (clusterId) query.clusterId = clusterId;
      if (severity) query.severity = severity;
      if (status) query.status = status;

      let dbAlerts = [];
      let totalCount = 0;
      try {
        dbAlerts = await Alert.find(query)
          .sort({ createdAt: -1 })
          .skip(parsedSkip)
          .limit(parsedLimit)
          .maxTimeMS(30000)
          .lean();
        totalCount = dbAlerts.length < parsedLimit ? parsedSkip + dbAlerts.length : await Alert.countDocuments(query).maxTimeMS(15000);
      } catch (dbErr) {
        console.warn(`[ALERTS] MongoDB query timed out for /recent: ${dbErr.message}`);
      }

      const mappedAlerts = dbAlerts.map(a => ({
        clusterId: a.clusterId,
        severity: a.severity,
        alertname: a.alertname,
        namespace: a.namespace,
        pod: a.pod,
        node: a.node,
        message: a.message,
        labels: a.labels,
        annotations: a.annotations,
        startsAt: a.startsAt,
        endsAt: a.endsAt,
        status: a.status,
        receivedAt: a.receivedAt
      }));

      console.log(`[ALERTS] Returning ${mappedAlerts.length}/${totalCount} MongoDB recent alerts for user ${userId}`);

      return res.json({
        success: true,
        alerts: mappedAlerts,
        pagination: {
          total: totalCount,
          limit: parsedLimit,
          skip: parsedSkip,
          hasMore: (parsedSkip + mappedAlerts.length) < totalCount
        },
        timeRange: {
          hours: parsedHours,
          since: parsedHours > 0 ? new Date(Date.now() - parsedHours * 60 * 60 * 1000) : null,
          until: new Date()
        }
      });
    }

    // Apply time filter on buffer (0 = all)
    if (parsedHours > 0) {
      const since = new Date(Date.now() - parsedHours * 60 * 60 * 1000).toISOString();
      allAlerts = allAlerts.filter(a => (a.startsAt || a.receivedAt || '') >= since);
    }

    // Apply filters
    if (clusterId) allAlerts = allAlerts.filter(a => a.clusterId === clusterId);
    if (severity) allAlerts = allAlerts.filter(a => a.severity === severity);
    if (status) allAlerts = allAlerts.filter(a => a.status === status);

    const totalCount = allAlerts.length;
    const alerts = allAlerts.slice(parsedSkip, parsedSkip + parsedLimit);

    console.log(`[ALERTS] Returning ${alerts.length}/${totalCount} buffered recent alerts for user ${userId}`);

    res.json({
      success: true,
      alerts,
      pagination: {
        total: totalCount,
        limit: parsedLimit,
        skip: parsedSkip,
        hasMore: (parsedSkip + alerts.length) < totalCount
      },
      timeRange: {
        hours: parsedHours,
        since: parsedHours > 0 ? new Date(Date.now() - parsedHours * 60 * 60 * 1000) : null,
        until: new Date()
      }
    });
  } catch (error) {
    console.error('[ERROR] Failed to fetch recent alerts:', error);
    res.status(500).json({ success: false, error: 'Failed to fetch alerts', message: error.message });
  }
});

/**
 * GET /api/alerts/historical
 * Fetch historical alerts before a specific timestamp
 *
 * Query params:
 * - before: Timestamp (required) - fetch alerts before this time
 * - limit: Max alerts to return (default: 100, max: 200)
 * - clusterId: Filter by cluster
 * - severity: Filter by severity
 */
router.get('/historical', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { before, limit = 100, clusterId, severity } = req.query;

    if (!before) {
      return res.status(400).json({
        success: false,
        error: 'Missing required parameter: before'
      });
    }

    // Validate timestamp
    const beforeTimestamp = parseInt(before);
    if (isNaN(beforeTimestamp)) {
      return res.status(400).json({
        success: false,
        error: 'Invalid timestamp format'
      });
    }

    const parsedLimit = Math.min(parseInt(limit) || 100, 200);

    // Read from in-memory buffer, filter before timestamp
    let allAlerts = req.app.locals.alertBuffer.get(userId) || [];
    allAlerts = allAlerts.filter(a => {
      const t = new Date(a.startsAt || a.receivedAt || 0).getTime();
      return t < beforeTimestamp;
    });
    if (clusterId) allAlerts = allAlerts.filter(a => a.clusterId === clusterId);
    if (severity) allAlerts = allAlerts.filter(a => a.severity === severity);

    const alerts = allAlerts.slice(0, parsedLimit);

    res.json({
      success: true,
      alerts,
      count: alerts.length,
      hasMore: alerts.length === parsedLimit,
      before: new Date(beforeTimestamp)
    });
  } catch (error) {
    console.error('[ERROR] Failed to fetch historical alerts:', error);
    res.status(500).json({ success: false, error: 'Failed to fetch historical alerts', message: error.message });
  }
});

/**
 * GET /api/alerts/stats
 * Get alert statistics
 *
 * Query params:
 * - hours: Time range (default: 24)
 * - clusterId: Filter by cluster
 */
router.get('/stats', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { hours = 24, clusterId } = req.query;
    const parsedHours = parseInt(hours) || 24;

    const since = new Date(Date.now() - parsedHours * 60 * 60 * 1000);

    const query = { userId, createdAt: { $gte: since } };
    if (clusterId) query.clusterId = clusterId;

    // Aggregate statistics
    const stats = await Alert.aggregate([
      { $match: query },
      {
        $group: {
          _id: {
            severity: '$severity',
            status: '$status'
          },
          count: { $sum: 1 }
        }
      }
    ]);

    // Format stats
    const formatted = {
      total: 0,
      bySeverity: {},
      byStatus: {}
    };

    stats.forEach(stat => {
      formatted.total += stat.count;

      if (!formatted.bySeverity[stat._id.severity]) {
        formatted.bySeverity[stat._id.severity] = 0;
      }
      formatted.bySeverity[stat._id.severity] += stat.count;

      if (!formatted.byStatus[stat._id.status]) {
        formatted.byStatus[stat._id.status] = 0;
      }
      formatted.byStatus[stat._id.status] += stat.count;
    });

    res.json({
      success: true,
      stats: formatted,
      timeRange: { hours: parsedHours, since, until: new Date() }
    });
  } catch (error) {
    console.error('[ERROR] Failed to fetch alert stats:', error);
    res.status(500).json({
      success: false,
      error: 'Failed to fetch statistics',
      message: error.message
    });
  }
});

/**
 * DELETE /api/alerts/prune
 * Manually prune old resolved alerts
 * (MongoDB TTL will auto-delete after 30 days, but this allows manual cleanup)
 *
 * Body:
 * - olderThanHours: Delete resolved alerts older than X hours (default: 168 = 7 days)
 */
router.delete('/prune', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { olderThanHours = 168 } = req.body; // Default: 7 days

    const cutoffTime = new Date(Date.now() - olderThanHours * 60 * 60 * 1000);

    const result = await Alert.deleteMany({
      userId,
      status: 'resolved',
      createdAt: { $lt: cutoffTime }
    });

    res.json({
      success: true,
      deleted: result.deletedCount,
      cutoffTime
    });
  } catch (error) {
    console.error('[ERROR] Failed to prune alerts:', error);
    res.status(500).json({
      success: false,
      error: 'Failed to prune alerts',
      message: error.message
    });
  }
});

/**
 * GET /api/alerts/enrichment/:alertname
 * Fetch enrichment data for a specific alert (REST fallback for Socket.IO)
 *
 * Query params:
 * - clusterId: Filter by cluster
 */
router.get('/enrichment/:alertname', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { alertname } = req.params;
    const { clusterId } = req.query;

    // First check in-memory buffer
    const userBuf = req.app.locals.alertBuffer.get(userId) || [];
    const buffered = userBuf.find(a =>
      a.alertname === alertname && (!clusterId || a.clusterId === clusterId)
    );

    if (buffered?.enrichment) {
      return res.json({ success: true, enrichment: buffered.enrichment, status: 'complete' });
    }

    // Fallback to MongoDB
    const query = { userId, alertname };
    if (clusterId) query.clusterId = clusterId;

    const alert = await Alert.findOne(query)
      .sort({ receivedAt: -1 })
      .select('enrichment alertname namespace pod clusterId')
      .lean();

    if (!alert || !alert.enrichment) {
      return res.json({ success: true, enrichment: null, status: 'pending' });
    }

    res.json({ success: true, enrichment: alert.enrichment, status: 'complete' });
  } catch (error) {
    console.error('[ENRICHMENT] Fetch failed:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

/**
 * POST /api/alerts/root-cause
 * Analyze an alert with Claude AI and return root cause analysis
 * Now includes enrichment data (logs, metrics, events) for better analysis
 *
 * Body: { alert: <alert object> }
 */
router.post('/root-cause', protect, async (req, res) => {
  try {
    const { alert } = req.body;
    if (!alert) {
      return res.status(400).json({ success: false, error: 'Missing alert data' });
    }

    const labels = alert.labels || {};
    const annotations = alert.annotations || {};

    // Determine which data sources apply based on alert type
    const dataSources = ['fetch_configuration_changes', 'kubectl_describe', 'kubectl_get_by_name'];
    if (alert.pod || labels.container) {
      dataSources.push('kubectl_previous_logs_all_containers');
      dataSources.push('kubectl_logs_all_containers');
    }
    dataSources.push('list_prometheus_rules');
    if (alert.namespace) dataSources.push('kubectl_get_events');

    // Fallback analysis if no API key configured
    if (!process.env.ANTHROPIC_API_KEY) {
      return res.json({
        success: true,
        keyFindings: [
          `Alert "${alert.alertname}" is ${alert.status} in namespace "${alert.namespace || 'unknown'}"`,
          alert.pod ? `Affected pod: ${alert.pod}` : 'No specific pod identified in alert labels',
          `Severity: ${alert.severity || 'unknown'} — requires attention`,
          annotations.description ? `Description: ${annotations.description}` : 'No description provided in annotations',
          labels.container ? `Container involved: ${labels.container}` : 'Container information not available'
        ],
        rootCause: `Configure ANTHROPIC_API_KEY in authService/.env for AI-powered root cause analysis.\n\nBased on available data:\n- Alert: ${alert.alertname}\n- Status: ${alert.status}\n- Namespace: ${alert.namespace || 'N/A'}\n- Severity: ${alert.severity || 'N/A'}\n\n${annotations.description || annotations.summary || 'No additional context available.'}`,
        dataSources
      });
    }

    // Build alert summary for Claude
    const alertSummary = {
      name: alert.alertname,
      status: alert.status,
      severity: alert.severity,
      namespace: alert.namespace,
      pod: alert.pod,
      node: alert.node,
      cluster: alert.clusterName || alert.clusterId,
      description: annotations.description || alert.message || annotations.summary,
      labels: Object.fromEntries(
        Object.entries(labels).filter(([k]) => !['__name__', 'alertname'].includes(k)).slice(0, 15)
      ),
      annotations: Object.fromEntries(Object.entries(annotations).slice(0, 10)),
      startsAt: alert.startsAt,
    };

    // Include enrichment data if available (kubectl, metrics, logs, events)
    if (alert.enrichment?.data) {
      const e = alert.enrichment.data;
      alertSummary.enrichment = {};

      if (e.describe?.status?.containerStatuses) {
        alertSummary.enrichment.containerStatuses = e.describe.status.containerStatuses;
      }
      if (e.currentLogs?.containers) {
        alertSummary.enrichment.logErrors = e.currentLogs.containers.map(c => ({
          container: c.name,
          errors: (c.errors || []).slice(0, 10),
          errorCount: c.errorCount,
          warningCount: c.warningCount
        }));
      }
      if (e.previousLogs?.containers) {
        alertSummary.enrichment.previousLogErrors = e.previousLogs.containers
          .filter(c => c.errors?.length > 0)
          .map(c => ({ container: c.name, errors: (c.errors || []).slice(0, 5) }));
      }
      if (e.events?.events) {
        alertSummary.enrichment.recentEvents = e.events.events.slice(0, 10);
      }
      if (e.cpuMetrics && !e.cpuMetrics.error) {
        alertSummary.enrichment.cpu = { current: e.cpuMetrics.current, max: e.cpuMetrics.max, spikeDetected: e.cpuMetrics.spikeDetected };
      }
      if (e.memoryMetrics && !e.memoryMetrics.error) {
        alertSummary.enrichment.memory = { currentBytes: e.memoryMetrics.currentBytes, maxBytes: e.memoryMetrics.maxBytes, oomRisk: e.memoryMetrics.oomRisk };
      }
      if (e.configChanges) {
        alertSummary.enrichment.configChanges = e.configChanges;
      }
      if (e.describe?.status?.containerStatuses?.[0]?.restartCount) {
        alertSummary.enrichment.restartCount = e.describe.status.containerStatuses[0].restartCount;
      }
    }

    const hasEnrichment = !!alertSummary.enrichment;
    const prompt = `You are a Kubernetes DevOps expert. Analyze this Prometheus alert and return a JSON object.

Alert data:
${JSON.stringify(alertSummary, null, 2)}

${hasEnrichment ? 'The alert includes real-time enrichment data with container statuses, log errors, K8s events, and resource metrics gathered at the time the alert fired. Use this data to provide a precise root cause analysis.' : 'No enrichment data available — analyze based on alert metadata only.'}

Return ONLY a valid JSON object with exactly these fields:
{
  "keyFindings": ["finding 1", "finding 2", "finding 3", "finding 4", "finding 5"],
  "rootCause": "2-3 paragraphs explaining the root cause, what likely triggered it, and main possible causes"
}

Be specific, technical, and reference actual values from the alert data. No markdown, no extra text.`;

    const response = await axios.post('https://api.anthropic.com/v1/messages', {
      model: 'claude-haiku-4-5-20251001',
      max_tokens: 1024,
      messages: [{ role: 'user', content: prompt }]
    }, {
      headers: {
        'x-api-key': process.env.ANTHROPIC_API_KEY,
        'anthropic-version': '2023-06-01',
        'content-type': 'application/json'
      },
      timeout: 30000
    });

    const text = response.data.content[0].text.trim();
    let analysis;
    try {
      // Extract JSON if Claude wrapped it in markdown code blocks
      const jsonMatch = text.match(/\{[\s\S]*\}/);
      analysis = JSON.parse(jsonMatch ? jsonMatch[0] : text);
    } catch {
      analysis = {
        keyFindings: [text.substring(0, 200)],
        rootCause: text
      };
    }

    res.json({
      success: true,
      keyFindings: analysis.keyFindings || [],
      rootCause: analysis.rootCause || 'Analysis unavailable',
      dataSources
    });

  } catch (error) {
    console.error('[ROOT CAUSE] Analysis failed:', error.message);
    res.status(500).json({
      success: false,
      error: 'Root cause analysis failed',
      message: error.message
    });
  }
});

// ─── GET /api/alerts/timeline-grouped ────────────────────────────────────────
router.get('/timeline-grouped', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { hours, clusterId, severity } = req.query;
    const parsedHours = (hours !== undefined && !isNaN(parseInt(hours))) ? parseInt(hours) : 48;
    const cacheKey = getTimelineGroupedCacheKey(userId, parsedHours, clusterId);
    const cached = timelineGroupedCache.get(cacheKey);

    // 1. Fresh cache — serve immediately
    if (cached && !cached.stale && Date.now() < cached.expiresAt) {
      return res.json({ ...cached.data, cached: true });
    }

    // 2. Stale cache — serve instantly and rebuild in background
    if (cached && cached.stale) {
      if (!inflightQueries.has(cacheKey)) {
        const matchStage = buildMatchStage(userId, parsedHours, clusterId, severity);
        const promise = runTimelineGroupedQuery(matchStage, parsedHours)
          .then(data => {
            if (!severity) timelineGroupedCache.set(cacheKey, { data, expiresAt: Date.now() + TIMELINE_CACHE_TTL, stale: false });
            return data;
          })
          .catch(() => null)
          .finally(() => inflightQueries.delete(cacheKey));
        inflightQueries.set(cacheKey, promise);
      }
      return res.json({ ...cached.data, cached: true, stale: true });
    }

    // 3. No cache — coalesce duplicate requests, then wait for result
    if (!inflightQueries.has(cacheKey)) {
      const matchStage = buildMatchStage(userId, parsedHours, clusterId, severity);
      const promise = runTimelineGroupedQuery(matchStage, parsedHours)
        .then(data => {
          if (!severity) timelineGroupedCache.set(cacheKey, { data, expiresAt: Date.now() + TIMELINE_CACHE_TTL, stale: false });
          return data;
        })
        .finally(() => inflightQueries.delete(cacheKey));
      inflightQueries.set(cacheKey, promise);
    }
    let data = await inflightQueries.get(cacheKey);
    // If warmer populated cache but promise resolved to null, read from cache
    if (!data) {
      const fromCache = timelineGroupedCache.get(cacheKey);
      data = fromCache?.data || { success: true, groups: [], timeRange: { hours: parsedHours, since: null, until: new Date() } };
    }
    res.json(data);
  } catch (error) {
    console.error('[TIMELINE-GROUPED] Failed:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

function buildMatchStage(userId, parsedHours, clusterId, severity) {
  const m = { userId };
  if (parsedHours > 0) m.receivedAt = { $gte: new Date(Date.now() - parsedHours * 3_600_000).toISOString() };
  if (clusterId) m.clusterId = clusterId;
  if (severity)  m.severity  = severity;
  return m;
}

// ─── GET /api/alerts/history/:alertname ─────────────────────────────────────
// Fetch detailed occurrences for a specific alert (used by the side panel).
// Much faster than loading all details in the timeline-grouped response.
router.get('/history/:alertname', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { alertname } = req.params;
    const { hours, limit = 30 } = req.query;
    const parsedHours = (hours !== undefined && !isNaN(parseInt(hours))) ? parseInt(hours) : 48;

    const match = { userId, alertname };
    if (parsedHours > 0) match.receivedAt = { $gte: new Date(Date.now() - parsedHours * 3_600_000).toISOString() };

    const parsedLimit = Math.min(parseInt(limit) || 200, 500);
    const docs = await Alert.aggregate([
      { $match: match },
      { $sort: { receivedAt: -1 } },
      { $limit: parsedLimit },
      { $project: { alertname: 1, receivedAt: 1, status: 1, severity: 1, message: 1, summary: 1, namespace: 1, pod: 1, clusterId: 1, clusterName: 1, enrichment: 1 } }
    ]);

    res.json({ success: true, alertname, occurrences: docs });
  } catch (error) {
    console.error('[ALERT-HISTORY] Failed:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

// ─── Trends endpoint ────────────────────────────────────────────────────────
// Uses sequential lightweight aggregations (no $facet, no $push).
// Each aggregation is small and fast (~40ms). Total: ~200ms.
router.get('/trends', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { hours = 24, clusterId } = req.query;
    const parsedHours = parseInt(hours) || 24;

    const since = new Date(Date.now() - parsedHours * 3_600_000).toISOString();
    const prevSince = new Date(Date.now() - parsedHours * 2 * 3_600_000).toISOString();

    const match = { userId, receivedAt: { $gte: since } };
    if (clusterId) match.clusterId = clusterId;
    const prevMatch = { userId, receivedAt: { $gte: prevSince, $lt: since } };
    if (clusterId) prevMatch.clusterId = clusterId;

    const isCrit = s => s === 'critical' || s === 'high';
    const isWarn = s => s === 'warning' || s === 'medium';

    // Q1: Summary — group by severity+status (tiny result, ~40ms)
    const summaryAgg = await Alert.aggregate([
      { $match: match },
      { $group: { _id: { s: '$severity', st: '$status' }, count: { $sum: 1 } } }
    ]);
    let total = 0, criticalCount = 0, warningCount = 0, infoCount = 0, firing = 0, resolved = 0;
    summaryAgg.forEach(r => {
      total += r.count;
      if (isCrit(r._id.s)) criticalCount += r.count;
      else if (isWarn(r._id.s)) warningCount += r.count;
      else infoCount += r.count;
      if (r._id.st === 'firing') firing += r.count; else resolved += r.count;
    });

    // Q2: Previous period severity counts (tiny, ~40ms)
    const prevAgg = await Alert.aggregate([
      { $match: prevMatch },
      { $group: { _id: '$severity', count: { $sum: 1 } } }
    ]);
    let prevTotal = 0, prevCritical = 0, prevWarning = 0, prevInfo = 0;
    prevAgg.forEach(r => {
      prevTotal += r.count;
      if (isCrit(r._id)) prevCritical += r.count;
      else if (isWarn(r._id)) prevWarning += r.count;
      else prevInfo += r.count;
    });

    // Q3: Top alerts + by-cluster + by-namespace + by-pod — one aggregation grouping by alertname (~50ms)
    const topAgg = await Alert.aggregate([
      { $match: match },
      { $group: {
        _id: '$alertname', count: { $sum: 1 },
        severity: { $first: '$severity' }, status: { $first: '$status' },
        lastSeen: { $max: '$receivedAt' }, namespace: { $first: '$namespace' },
        pod: { $first: '$pod' }, clusterId: { $first: '$clusterId' },
        clusterName: { $first: '$clusterName' },
      }},
      { $sort: { count: -1 } }
    ]);
    const topAlerts = topAgg.slice(0, 10).map(a => ({
      alertname: a._id, count: a.count, severity: a.severity,
      lastSeen: a.lastSeen, namespace: a.namespace,
      clusterId: a.clusterId, clusterName: a.clusterName, status: a.status
    }));

    // Q4: By cluster (~40ms)
    const clusterAgg = await Alert.aggregate([
      { $match: match },
      { $group: {
        _id: { cid: '$clusterId', cn: '$clusterName' }, count: { $sum: 1 },
        critical: { $sum: { $cond: [{ $in: ['$severity', ['critical', 'high']] }, 1, 0] } },
        warning:  { $sum: { $cond: [{ $in: ['$severity', ['warning', 'medium']] }, 1, 0] } },
        info:     { $sum: { $cond: [{ $in: ['$severity', ['info', 'low']] }, 1, 0] } }
      }},
      { $sort: { count: -1 } }, { $limit: 10 }
    ]);
    const byCluster = clusterAgg.map(c => ({
      clusterId: c._id.cid, clusterName: c._id.cn || c._id.cid,
      count: c.count, critical: c.critical, warning: c.warning, info: c.info
    }));

    // Q5: By namespace (~40ms)
    const nsAgg = await Alert.aggregate([
      { $match: match },
      { $group: {
        _id: '$namespace', count: { $sum: 1 },
        critical: { $sum: { $cond: [{ $in: ['$severity', ['critical', 'high']] }, 1, 0] } },
        warning:  { $sum: { $cond: [{ $in: ['$severity', ['warning', 'medium']] }, 1, 0] } },
        info:     { $sum: { $cond: [{ $in: ['$severity', ['info', 'low']] }, 1, 0] } }
      }},
      { $sort: { count: -1 } }, { $limit: 10 }
    ]);
    const byNamespace = nsAgg.map(n => ({
      namespace: n._id || 'unknown', count: n.count,
      critical: n.critical, warning: n.warning, info: n.info
    }));

    // Q6: By pod (~40ms)
    const podAgg = await Alert.aggregate([
      { $match: { ...match, pod: { $nin: [null, 'N/A', ''] } } },
      { $group: {
        _id: '$pod', count: { $sum: 1 },
        severity: { $first: '$severity' }, namespace: { $first: '$namespace' }
      }},
      { $sort: { count: -1 } }, { $limit: 10 }
    ]);
    const byPod = podAgg.map(p => ({
      pod: p._id, count: p.count, severity: p.severity, namespace: p.namespace
    }));

    // Q7: Over time — fetch only receivedAt + severity (minimal projection, ~50ms)
    const timeDocs = await Alert.find(match, { receivedAt: 1, severity: 1, _id: 0 }).lean();

    let bucketMinutes;
    if (parsedHours <= 6) bucketMinutes = 15;
    else if (parsedHours <= 24) bucketMinutes = 60;
    else if (parsedHours <= 72) bucketMinutes = 180;
    else bucketMinutes = 360;
    const bucketMs = bucketMinutes * 60 * 1000;
    const startMs = Date.now() - parsedHours * 3_600_000;

    // Sort and bucket
    timeDocs.sort((a, b) => (a.receivedAt > b.receivedAt ? 1 : -1));
    const overTime = [];
    let di = 0;
    for (let t = startMs; t < Date.now(); t += bucketMs) {
      const bStart = new Date(t).toISOString();
      const bEnd = new Date(t + bucketMs).toISOString();
      let crit = 0, warn = 0, inf = 0;
      while (di < timeDocs.length && timeDocs[di].receivedAt < bStart) di++;
      let j = di;
      while (j < timeDocs.length && timeDocs[j].receivedAt < bEnd) {
        if (isCrit(timeDocs[j].severity)) crit++;
        else if (isWarn(timeDocs[j].severity)) warn++;
        else inf++;
        j++;
      }
      overTime.push({ time: bStart, total: crit + warn + inf, critical: crit, warning: warn, info: inf });
    }

    // Q8: Recent 20
    const recentAlerts = await Alert.find(match)
      .sort({ receivedAt: -1 }).limit(20)
      .select('alertname severity status namespace pod clusterId clusterName receivedAt')
      .lean();

    res.json({
      success: true,
      timeRange: { hours: parsedHours, since, until: new Date().toISOString() },
      summary: {
        total, criticalCount, warningCount, infoCount, firing, resolved,
        delta: {
          total: total - prevTotal, critical: criticalCount - prevCritical,
          warning: warningCount - prevWarning, info: infoCount - prevInfo
        }
      },
      topAlerts, byCluster, byNamespace, byPod, overTime, recentAlerts
    });
  } catch (error) {
    console.error('[TRENDS] Failed:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

/**
 * GET /api/alerts/for-correlation
 * Dedicated endpoint for the correlation engine — always reads from MongoDB.
 */
router.get('/for-correlation', protect, async (req, res) => {
  try {
    const userId = req.user._id.toString();
    const { hours = 48, clusterId, limit = 500 } = req.query;
    const parsedHours = parseInt(hours) || 48;
    const parsedLimit = Math.min(parseInt(limit) || 500, 1000);

    const query = { userId };
    if (parsedHours > 0) {
      query.createdAt = { $gte: new Date(Date.now() - parsedHours * 3600000) };
    }
    if (clusterId) query.clusterId = clusterId;

    const alerts = await Alert.find(query)
      .sort({ createdAt: -1 })
      .limit(parsedLimit)
      .select('alertname severity status pod namespace clusterId receivedAt startsAt endsAt message userId')
      .maxTimeMS(90000)
      .lean();

    const mapped = alerts.map(a => ({
      _id: a._id?.toString(),
      clusterId: a.clusterId,
      severity: a.severity,
      alertname: a.alertname,
      namespace: a.namespace,
      pod: a.pod,
      node: a.node,
      message: a.message,
      labels: a.labels,
      annotations: a.annotations,
      startsAt: a.startsAt,
      endsAt: a.endsAt,
      status: a.status,
      receivedAt: a.receivedAt,
      userId: a.userId,
    }));

    res.json({ success: true, alerts: mapped });
  } catch (error) {
    console.error('[ALERTS] for-correlation error:', error.message);
    res.status(500).json({ success: false, error: error.message });
  }
});

module.exports = router;
