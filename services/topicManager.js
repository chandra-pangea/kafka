const { producer, consumer } = require('../kafkaConfig');

// Store user subscriptions in memory
// In production, you should use a database
const userSubscriptions = new Map();
const topicCallbacks = new Map();

// Topic types for validation
const TOPIC_TYPES = {
    BROADCAST: 'broadcast',
    DIRECT: 'direct',
    GROUP: 'group'
};

// Store topic configurations
const topicConfigurations = new Map();

class TopicManager {
    // Create or update topic configuration
    static setTopicConfig(topicName, config) {
        topicConfigurations.set(topicName, {
            type: config.type || TOPIC_TYPES.DIRECT,
            partitions: config.partitions || 1,
            replicas: config.replicas || 1,
            retention: config.retention || '24h',
            ...config
        });
        return topicConfigurations.get(topicName);
    }

    // Get topic configuration
    static getTopicConfig(topicName) {
        return topicConfigurations.get(topicName);
    }

    // Subscribe a user to topics
    static async subscribeUser(userId, topics) {
        console.log('\n👤 User Subscription Request:');
        console.log('   User ID:', userId);
        
        if (!Array.isArray(topics)) {
            topics = [topics];
        }

        if (!userSubscriptions.has(userId)) {
            userSubscriptions.set(userId, new Set());
            console.log('   Creating new subscription for user');
        }

        const userSubs = userSubscriptions.get(userId);
        topics.forEach(topic => {
            if (!userSubs.has(topic)) {
                console.log('   Subscribing to topic:', topic);
                userSubs.add(topic);
            }
        });

        // Subscribe to topics at Kafka level if not already subscribed
        const allTopics = Array.from(userSubs);
        await consumer.subscribe({ topics: allTopics });

        console.log('   Current subscriptions:', Array.from(userSubs).join(', '));
        console.log('✅ Subscription updated successfully!\n');

        return Array.from(userSubs);
    }

    // Unsubscribe a user from topics
    static unsubscribeUser(userId, topics) {
        if (!userSubscriptions.has(userId)) {
            return [];
        }

        const userSubs = userSubscriptions.get(userId);
        if (!Array.isArray(topics)) {
            topics = [topics];
        }

        topics.forEach(topic => userSubs.delete(topic));
        return Array.from(userSubs);
    }

    // Get user's subscriptions
    static getUserSubscriptions(userId) {
        return Array.from(userSubscriptions.get(userId) || []);
    }

    // Register callback for topic messages
    static registerTopicCallback(topic, callback) {
        topicCallbacks.set(topic, callback);
    }

    // Broadcast message to all subscribers of a topic
    static async broadcastToTopic(topic, message) {
        try {
            const messageToSend = typeof message === 'string' ? message : JSON.stringify(message);
            console.log('\n📤 Broadcasting message:');
            console.log('   Topic:', topic);
            console.log('   Message:', messageToSend);
            console.log('   Time:', new Date().toISOString());

            await producer.send({
                topic,
                messages: [
                    {
                        value: messageToSend,
                        timestamp: Date.now()
                    }
                ]
            });

            console.log('✅ Message broadcast successful!\n');
            return true;
        } catch (error) {
            console.error('❌ Error broadcasting message:', error);
            throw error;
        }
    }

    // Send message to specific users
    static async sendToUsers(userIds, message, topic) {
        try {
            console.log('\n📤 Sending directed messages:');
            console.log('   Topic:', topic);
            console.log('   Target Users:', userIds.join(', '));
            console.log('   Time:', new Date().toISOString());

            const messages = userIds.map(userId => {
                const messageWithUser = {
                    ...message,
                    targetUserId: userId
                };
                console.log(`   Message for ${userId}:`, messageWithUser);
                return {
                    value: JSON.stringify(messageWithUser),
                    timestamp: Date.now()
                };
            });

            await producer.send({
                topic,
                messages
            });

            console.log('✅ Messages sent successfully!\n');
            return true;
        } catch (error) {
            console.error('❌ Error sending messages to users:', error);
            throw error;
        }
    }

    // Initialize message consumer
    static async initializeConsumer() {
        console.log('\n🚀 Initializing Kafka message consumer...');
        
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                console.log('\n📥 Received message:');
                console.log('   Topic:', topic);
                console.log('   Partition:', partition);
                console.log('   Time:', new Date().toISOString());

                const callback = topicCallbacks.get(topic);
                if (callback) {
                    const value = message.value.toString();
                    let parsedValue;
                    try {
                        parsedValue = JSON.parse(value);
                        console.log('   Message content:', JSON.stringify(parsedValue, null, 2));
                    } catch {
                        parsedValue = value;
                        console.log('   Message content:', value);
                    }

                    console.log('   Processing message with registered callback...');
                    await callback(parsedValue, { topic, partition });
                    console.log('✅ Message processed successfully!\n');
                } else {
                    console.log('⚠️ No callback registered for topic:', topic);
                }
            }
        });

        console.log('✅ Consumer initialized successfully!\n');
    }

    // Get topic types
    static getTopicTypes() {
        return TOPIC_TYPES;
    }
}

module.exports = TopicManager;