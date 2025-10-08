const express = require('express');
const bodyParser = require('body-parser');
const {
  connectProducer,
  connectConsumer,
  producer
} = require('./kafkaConfig');
const TopicManager = require('./services/topicManager');
const messageRoutes = require('./routes/messageRoutes');

const app = express();
app.use(bodyParser.json());

// Use message routes
app.use('/api/messages', messageRoutes);

// Basic routes for backward compatibility
app.post('/api/user-event', async (req, res) => {
  try {
    const { message } = req.body;
    await producer.send({
      topic: 'user-events',
      messages: [
        { 
          value: JSON.stringify(message)
        }
      ]
    });
    res.json({ status: 'success', message: 'Event sent successfully' });
  } catch (error) {
    console.error('Error sending message:', error);
    res.status(500).json({ status: 'error', message: error.message });
  }
});

// Default error handler
app.use((err, req, res, next) => {
  console.log('\n❌ Error in request:');
  console.log('   Path:', req.path);
  console.log('   Method:', req.method);
  console.log('   Time:', new Date().toISOString());
  console.log('   Error:', err.message);
  console.log('   Stack:', err.stack);
  res.status(500).json({ error: 'Something went wrong!' });
});

// Connect to Kafka when the application starts
const initializeKafka = async () => {
  await connectProducer();
  await connectConsumer();

  // Initialize the consumer with default message handler
  await TopicManager.initializeConsumer();

  // Register default message handlers for different message types
  TopicManager.registerTopicCallback('user-events', async (message, metadata) => {
    console.log('\n🔔 Processing User Event:');
    console.log('   Type: User Event');
    console.log('   Metadata:', metadata);
    console.log('   Message:', JSON.stringify(message, null, 2));
    console.log('   Time:', new Date().toISOString());
    // Handle user events (e.g., notify connected clients via WebSocket)
  });

  TopicManager.registerTopicCallback('notifications', async (message, metadata) => {
    console.log('\n🔔 Processing Notification:');
    console.log('   Type: Notification');
    console.log('   Metadata:', metadata);
    console.log('   Message:', JSON.stringify(message, null, 2));
    console.log('   Time:', new Date().toISOString());
    // Handle notifications (e.g., send push notifications)
  });

  TopicManager.registerTopicCallback('data-stream', async (message, metadata) => {
    console.log('\n🔔 Processing Data Stream:');
    console.log('   Type: Data Stream');
    console.log('   Metadata:', metadata);
    console.log('   Message:', JSON.stringify(message, null, 2));
    console.log('   Time:', new Date().toISOString());
    // Handle data stream messages
  });

  // Configure default topics
  TopicManager.setTopicConfig('user-events', {
    type: TopicManager.getTopicTypes().BROADCAST,
    partitions: 3,
    retention: '24h'
  });

  TopicManager.setTopicConfig('notifications', {
    type: TopicManager.getTopicTypes().DIRECT,
    partitions: 5,
    retention: '72h'
  });

  TopicManager.setTopicConfig('data-stream', {
    type: TopicManager.getTopicTypes().GROUP,
    partitions: 3,
    retention: '48h'
  });
};

const PORT = process.env.PORT || 3001;

// Start the server
const startServer = async () => {
  try {
    await initializeKafka();
    app.listen(PORT, () => {
      console.log(`Server is running on port ${PORT}`);
    });
  } catch (error) {
    console.error('Failed to initialize Kafka:', error);
    process.exit(1);
  }
};

startServer();