const express = require('express');
const router = express.Router();
const TopicManager = require('../services/topicManager');

// Get all topic types
router.get('/topic-types', (req, res) => {
    res.json(TopicManager.getTopicTypes());
});

// Configure a topic
router.post('/topic-config', async (req, res) => {
    try {
        const { topicName, config } = req.body;
        if (!topicName || !config) {
            return res.status(400).json({ error: 'Topic name and configuration are required' });
        }

        const topicConfig = TopicManager.setTopicConfig(topicName, config);
        res.json(topicConfig);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get topic configuration
router.get('/topic-config/:topicName', (req, res) => {
    const config = TopicManager.getTopicConfig(req.params.topicName);
    if (!config) {
        return res.status(404).json({ error: 'Topic configuration not found' });
    }
    res.json(config);
});

// Subscribe user to topics
router.post('/subscribe', async (req, res) => {
    try {
        const { userId, topics } = req.body;
        if (!userId || !topics) {
            return res.status(400).json({ error: 'User ID and topics are required' });
        }

        const subscriptions = await TopicManager.subscribeUser(userId, topics);
        res.json({ userId, subscriptions });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Unsubscribe user from topics
router.post('/unsubscribe', (req, res) => {
    try {
        const { userId, topics } = req.body;
        if (!userId || !topics) {
            return res.status(400).json({ error: 'User ID and topics are required' });
        }

        const subscriptions = TopicManager.unsubscribeUser(userId, topics);
        res.json({ userId, subscriptions });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get user's subscriptions
router.get('/subscriptions/:userId', (req, res) => {
    const subscriptions = TopicManager.getUserSubscriptions(req.params.userId);
    res.json({ userId: req.params.userId, subscriptions });
});

// Broadcast message to topic
router.post('/broadcast', async (req, res) => {
    try {
        const { topic, message } = req.body;
        if (!topic || !message) {
            return res.status(400).json({ error: 'Topic and message are required' });
        }

        await TopicManager.broadcastToTopic(topic, message);
        res.json({ success: true, topic });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Send message to specific users
router.post('/send', async (req, res) => {
    try {
        const { userIds, message, topic } = req.body;
        if (!userIds || !Array.isArray(userIds) || !message || !topic) {
            return res.status(400).json({ error: 'User IDs array, message, and topic are required' });
        }

        await TopicManager.sendToUsers(userIds, message, topic);
        res.json({ success: true, userIds, topic });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

module.exports = router;