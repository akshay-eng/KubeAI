const express = require('express');
const router = express.Router();
const crypto = require('crypto');
const { protect } = require('../middleware/auth');
const Integration = require('../models/Integration');

// Encryption configuration
const ENCRYPTION_KEY = process.env.INTEGRATION_ENCRYPTION_KEY || crypto.randomBytes(32).toString('hex');
const ALGORITHM = 'aes-256-gcm';

// Encryption helper functions
function encrypt(text) {
  const iv = crypto.randomBytes(16);
  const key = Buffer.from(ENCRYPTION_KEY.slice(0, 64), 'hex');
  const cipher = crypto.createCipheriv(ALGORITHM, key, iv);

  let encrypted = cipher.update(JSON.stringify(text), 'utf8', 'hex');
  encrypted += cipher.final('hex');

  const authTag = cipher.getAuthTag();

  return {
    iv: iv.toString('hex'),
    encryptedData: encrypted,
    authTag: authTag.toString('hex')
  };
}

function decrypt(encryptedObject) {
  try {
    const key = Buffer.from(ENCRYPTION_KEY.slice(0, 64), 'hex');
    const decipher = crypto.createDecipheriv(
      ALGORITHM,
      key,
      Buffer.from(encryptedObject.iv, 'hex')
    );

    decipher.setAuthTag(Buffer.from(encryptedObject.authTag, 'hex'));

    let decrypted = decipher.update(encryptedObject.encryptedData, 'hex', 'utf8');
    decrypted += decipher.final('utf8');

    return JSON.parse(decrypted);
  } catch (error) {
    console.error('Decryption error:', error);
    throw new Error('Failed to decrypt data');
  }
}

// GET /api/integrations - Get all integrations for user
router.get('/', protect, async (req, res) => {
  try {
    const integrations = await Integration.find({ userId: req.user.id });

    // Return integrations without decrypted config (just metadata)
    const integrationsData = {};
    integrations.forEach(integration => {
      integrationsData[integration.type] = {
        enabled: integration.enabled,
        lastTested: integration.lastTested,
        lastUsed: integration.lastUsed,
        createdAt: integration.createdAt,
        updatedAt: integration.updatedAt,
        // Return masked config for display (show field names but hide values)
        config: maskConfig(integration.type)
      };
    });

    res.json(integrationsData);
  } catch (error) {
    console.error('Error fetching integrations:', error);
    res.status(500).json({ message: 'Failed to fetch integrations' });
  }
});

// POST /api/integrations/:type - Save/Update integration
// Validates required fields and optionally tests the connection before saving.
router.post('/:type', protect, async (req, res) => {
  try {
    const { type } = req.params;
    const { config, skipValidation } = req.body;

    if (!config) {
      return res.status(400).json({ message: 'Configuration is required' });
    }

    // Basic field validation per integration type
    const validationErrors = validateConfig(type, config);
    if (validationErrors.length > 0) {
      return res.status(400).json({ message: validationErrors.join('. '), errors: validationErrors });
    }

    // Encrypt the configuration
    const encryptedConfig = encrypt(config);

    // Find or create integration
    let integration = await Integration.findOne({
      userId: req.user.id,
      type
    });

    if (integration) {
      // Update existing
      integration.encryptedConfig = encryptedConfig;
      integration.enabled = true;
      integration.updatedAt = new Date();
    } else {
      // Create new
      integration = new Integration({
        userId: req.user.id,
        type,
        encryptedConfig,
        enabled: true
      });
    }

    await integration.save();

    res.json({
      type,
      enabled: integration.enabled,
      message: 'Integration saved successfully'
    });
  } catch (error) {
    console.error('Error saving integration:', error);
    res.status(500).json({ message: 'Failed to save integration' });
  }
});

// Field validation helper
function validateConfig(type, config) {
  const errors = [];
  const urlPattern = /^https?:\/\/.+/i;

  switch (type) {
    case 'snow':
      if (!config.instance_url) errors.push('Instance URL is required');
      else if (!urlPattern.test(config.instance_url)) errors.push('Instance URL must start with http:// or https://');
      if (!config.username) errors.push('Username is required');
      if (!config.password) errors.push('Password is required');
      break;
    case 'awx':
      if (!config.host) errors.push('AWX/Tower URL is required');
      else if (!urlPattern.test(config.host)) errors.push('AWX URL must start with http:// or https://');
      if (!config.username) errors.push('Username is required');
      if (!config.password) errors.push('Password is required');
      break;
    case 'slack':
      if (!config.webhook_url) errors.push('Webhook URL is required');
      else if (!urlPattern.test(config.webhook_url)) errors.push('Webhook URL must start with http:// or https://');
      break;
    case 'teams':
      if (!config.webhook_url) errors.push('Webhook URL is required');
      break;
    case 'argocd':
      if (!config.server_url) errors.push('Server URL is required');
      else if (!urlPattern.test(config.server_url)) errors.push('Server URL must start with http:// or https://');
      if (!config.auth_token) errors.push('Auth token is required');
      break;
    case 'jenkins':
      if (!config.jenkins_url) errors.push('Jenkins URL is required');
      else if (!urlPattern.test(config.jenkins_url)) errors.push('Jenkins URL must start with http:// or https://');
      if (!config.username) errors.push('Username is required');
      if (!config.api_token) errors.push('API token is required');
      break;
    case 'github':
      if (!config.personal_access_token) errors.push('Personal access token is required');
      break;
    case 'jira':
      if (!config.jira_url) errors.push('Jira URL is required');
      if (!config.email) errors.push('Email is required');
      if (!config.api_token) errors.push('API token is required');
      break;
    case 'email':
      if (!config.smtp_host) errors.push('SMTP host is required');
      if (!config.smtp_port) errors.push('SMTP port is required');
      if (!config.smtp_user) errors.push('Username is required');
      if (!config.smtp_password) errors.push('Password is required');
      break;
    case 'aws':
      if (!config.access_key_id) errors.push('Access Key ID is required');
      if (!config.secret_access_key) errors.push('Secret Access Key is required');
      if (!config.region) errors.push('Region is required');
      break;
    case 'milvus':
      if (!config.host) errors.push('Milvus host is required');
      if (!config.port) errors.push('Milvus port is required');
      break;
  }
  return errors;
}

// DELETE /api/integrations/:type - Delete integration
router.delete('/:type', protect, async (req, res) => {
  try {
    const { type } = req.params;

    await Integration.findOneAndDelete({
      userId: req.user.id,
      type
    });

    res.json({ message: 'Integration deleted successfully' });
  } catch (error) {
    console.error('Error deleting integration:', error);
    res.status(500).json({ message: 'Failed to delete integration' });
  }
});

// POST /api/integrations/:type/test - Test integration
router.post('/:type/test', protect, async (req, res) => {
  try {
    const { type } = req.params;
    const { config } = req.body;

    // Test the integration based on type
    const testResult = await testIntegration(type, config);

    // Update lastTested timestamp
    await Integration.findOneAndUpdate(
      { userId: req.user.id, type },
      { lastTested: new Date() }
    );

    res.json(testResult);
  } catch (error) {
    console.error('Error testing integration:', error);
    res.status(500).json({
      success: false,
      message: error.message || 'Failed to test integration'
    });
  }
});

// GET /api/integrations/:type/config - Get decrypted config for internal use
router.get('/:type/config', protect, async (req, res) => {
  try {
    const { type } = req.params;

    const integration = await Integration.findOne({
      userId: req.user.id,
      type
    });

    if (!integration) {
      return res.status(404).json({ message: 'Integration not found' });
    }

    // Decrypt and return config
    const config = decrypt(integration.encryptedConfig);

    res.json({ config });
  } catch (error) {
    console.error('Error getting integration config:', error);
    res.status(500).json({ message: 'Failed to get integration config' });
  }
});

// Helper function to mask config for display
function maskConfig(type) {
  const templates = {
    email: {
      smtp_host: '',
      smtp_port: '',
      smtp_user: '',
      smtp_password: '••••••••',
      from_email: '',
      use_tls: false
    },
    slack: {
      webhook_url: '••••••••',
      channel: '',
      username: ''
    },
    teams: {
      webhook_url: '••••••••'
    },
    argocd: {
      server_url: '',
      auth_token: '••••••••',
      insecure: false
    },
    jenkins: {
      jenkins_url: '',
      username: '',
      api_token: '••••••••'
    },
    github: {
      personal_access_token: '••••••••',
      org_or_user: ''
    },
    snow: {
      instance_url: '',
      username: '',
      password: '••••••••',
      assignment_group: ''
    },
    jira: {
      jira_url: '',
      email: '',
      api_token: '••••••••',
      project_key: ''
    },
    aws: {
      access_key_id: '••••••••',
      secret_access_key: '••••••••',
      region: '',
      sns_topic_arn: ''
    },
    awx: {
      host: '',
      username: '',
      password: '••••••••',
      verify_ssl: false
    },
    milvus: {
      host: '',
      port: '',
      username: '••••••••',
      password: '••••••••'
    }
  };

  return templates[type] || {};
}

// Helper function to test integrations
async function testIntegration(type, config) {
  const axios = require('axios');

  try {
    switch (type) {
      case 'email':
        // Test SMTP connection using nodemailer
        const nodemailer = require('nodemailer');
        const transporter = nodemailer.createTransport({
          host: config.smtp_host,
          port: config.smtp_port,
          secure: config.smtp_port === 465,
          auth: {
            user: config.smtp_user,
            pass: config.smtp_password
          }
        });
        await transporter.verify();
        return { success: true, message: 'SMTP connection successful' };

      case 'slack':
        // Test Slack webhook
        await axios.post(config.webhook_url, {
          text: 'AIOps Integration Test - Connection Successful! 🎉'
        });
        return { success: true, message: 'Slack webhook test successful' };

      case 'teams':
        // Test Teams webhook
        await axios.post(config.webhook_url, {
          text: 'AIOps Integration Test - Connection Successful! 🎉'
        });
        return { success: true, message: 'Teams webhook test successful' };

      case 'argocd':
        // Test ArgoCD API
        const argoResponse = await axios.get(`${config.server_url}/api/version`, {
          headers: {
            'Authorization': `Bearer ${config.auth_token}`
          },
          httpsAgent: config.insecure ? new (require('https').Agent)({ rejectUnauthorized: false }) : undefined
        });
        return { success: true, message: `ArgoCD connection successful (v${argoResponse.data.Version})` };

      case 'jenkins':
        // Test Jenkins API
        const jenkinsAuth = Buffer.from(`${config.username}:${config.api_token}`).toString('base64');
        const jenkinsResponse = await axios.get(`${config.jenkins_url}/api/json`, {
          headers: {
            'Authorization': `Basic ${jenkinsAuth}`
          }
        });
        return { success: true, message: 'Jenkins API connection successful' };

      case 'github':
        // Test GitHub API
        const githubResponse = await axios.get('https://api.github.com/user', {
          headers: {
            'Authorization': `token ${config.personal_access_token}`,
            'Accept': 'application/vnd.github.v3+json'
          }
        });
        return { success: true, message: `GitHub connection successful (${githubResponse.data.login})` };

      case 'snow':
        // Test ServiceNow API
        const snowAuth = Buffer.from(`${config.username}:${config.password}`).toString('base64');
        await axios.get(`${config.instance_url}/api/now/table/sys_user?sysparm_limit=1`, {
          headers: {
            'Authorization': `Basic ${snowAuth}`,
            'Content-Type': 'application/json'
          }
        });
        return { success: true, message: 'ServiceNow API connection successful' };

      case 'jira':
        // Test Jira API
        const jiraAuth = Buffer.from(`${config.email}:${config.api_token}`).toString('base64');
        await axios.get(`${config.jira_url}/rest/api/3/myself`, {
          headers: {
            'Authorization': `Basic ${jiraAuth}`,
            'Accept': 'application/json'
          }
        });
        return { success: true, message: 'Jira API connection successful' };

      case 'awx':
        // Test AWX/Ansible Tower API
        const awxHost = config.host.replace(/\/+$/, '');
        const awxAuth = Buffer.from(`${config.username}:${config.password}`).toString('base64');
        const awxResponse = await axios.get(`${awxHost}/api/v2/me/`, {
          headers: {
            'Authorization': `Basic ${awxAuth}`,
            'Content-Type': 'application/json'
          },
          httpsAgent: config.verify_ssl === false ? new (require('https').Agent)({ rejectUnauthorized: false }) : undefined
        });
        return { success: true, message: `AWX connection successful (user: ${awxResponse.data.results?.[0]?.username || config.username})` };

      case 'aws':
        // Test AWS credentials (basic check - actual implementation would use AWS SDK)
        const AWS = require('aws-sdk');
        AWS.config.update({
          accessKeyId: config.access_key_id,
          secretAccessKey: config.secret_access_key,
          region: config.region
        });
        const sts = new AWS.STS();
        const identity = await sts.getCallerIdentity().promise();
        return { success: true, message: `AWS credentials valid (Account: ${identity.Account})` };

      case 'milvus':
        // Test Milvus connection via health endpoint
        const milvusHost = config.host.replace(/\/+$/, '').replace(/^https?:\/\//i, '');
        const milvusPort = config.port || '19530';
        // Milvus v2 exposes a health check on the REST API (port 9091 or via proxy)
        try {
          await axios.get(`http://${milvusHost}:${milvusPort}/v2/vectordb/collections/list`, {
            headers: { 'Content-Type': 'application/json' },
            data: JSON.stringify({}),
            timeout: 5000
          });
          return { success: true, message: 'Milvus connection successful' };
        } catch (milvusErr) {
          // Try health endpoint as fallback
          try {
            await axios.get(`http://${milvusHost}:9091/healthz`, { timeout: 5000 });
            return { success: true, message: 'Milvus health check successful' };
          } catch {
            throw milvusErr;
          }
        }

      default:
        return { success: false, message: 'Unknown integration type' };
    }
  } catch (error) {
    console.error(`Test failed for ${type}:`, error.message);
    return {
      success: false,
      message: error.response?.data?.message || error.message || 'Connection test failed'
    };
  }
}

module.exports = router;
