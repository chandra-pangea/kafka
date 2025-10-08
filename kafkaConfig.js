const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-express-app',
  brokers: ['localhost:9092'],
  retry: {
    initialRetryTime: 1000,
    retries: 15,
    maxRetryTime: 30000
  }
});

const producer = kafka.producer({
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
});

const consumer = kafka.consumer({ 
  groupId: 'express-group',
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
});

const connectProducer = async () => {
  try {
    await producer.connect();
    console.log('Producer connected successfully');
  } catch (error) {
    console.error('Error connecting the producer: ', error);
  }
};

const connectConsumer = async () => {
  try {
    await consumer.connect();
    console.log('Consumer connected successfully');
  } catch (error) {
    console.error('Error connecting the consumer: ', error);
  }
};

const disconnectProducer = async () => {
  try {
    await producer.disconnect();
    console.log('Producer disconnected successfully');
  } catch (error) {
    console.error('Error disconnecting the producer: ', error);
  }
};

const disconnectConsumer = async () => {
  try {
    await consumer.disconnect();
    console.log('Consumer disconnected successfully');
  } catch (error) {
    console.error('Error disconnecting the consumer: ', error);
  }
};

const produceMessage = async (topic, message) => {
  try {
    await producer.send({
      topic,
      messages: [{ value: JSON.stringify(message) }],
    });
    console.log(`Message sent to topic ${topic}`);
    return true;
  } catch (error) {
    console.error('Error producing message: ', error);
    return false;
  }
};

module.exports = {
  kafka,
  producer,
  consumer,
  connectProducer,
  connectConsumer,
  disconnectProducer,
  disconnectConsumer,
  produceMessage,
};