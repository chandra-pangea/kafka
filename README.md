# Kafka Express Demo Application

This is a demo application showing how to use Apache Kafka with Express.js for pub/sub and data streaming scenarios.

## Prerequisites

- Node.js installed
- Apache Kafka running (on localhost:9092)

## Installation

1. Clone this repository
2. Run `npm install`
3. Start the application with `npm start`

## API Endpoints

### 1. User Events
```bash
POST /api/user-event
{
    "userId": "user123",
    "event": "login",
    "data": {
        "ip": "192.168.1.1",
        "device": "mobile"
    }
}
```

### 2. Notifications
```bash
POST /api/notify
{
    "recipient": "user123",
    "type": "email",
    "content": "Welcome to our platform!"
}
```

### 3. Data Streaming
```bash
POST /api/stream-data
{
    "dataType": "sensor",
    "value": {
        "temperature": 25.5,
        "humidity": 60
    }
}
```

### 4. Health Check
```bash
GET /health
```

## Testing the Application

1. Start your Kafka server
2. Start this application
3. Use curl or Postman to send requests to the endpoints
4. Check the console logs to see the messages being consumed

### Example curl commands:

1. Send a user event:
```bash
curl -X POST http://localhost:3000/api/user-event -H "Content-Type: application/json" -d '{
    "userId": "user123",
    "event": "login",
    "data": {
        "ip": "192.168.1.1",
        "device": "mobile"
    }
}'
```

2. Send a notification:
```bash
curl -X POST http://localhost:3000/api/notify -H "Content-Type: application/json" -d '{
    "recipient": "user123",
    "type": "email",
    "content": "Welcome to our platform!"
}'
```

3. Stream data:
```bash
curl -X POST http://localhost:3000/api/stream-data -H "Content-Type: application/json" -d '{
    "dataType": "sensor",
    "value": {
        "temperature": 25.5,
        "humidity": 60
    }
}'
```

## Architecture

The application demonstrates three different Kafka use cases:
1. User Events: Track user activities
2. Notifications: Send notifications to users
3. Data Streaming: Handle continuous data streams

Each use case has its own Kafka topic:
- user-events
- notifications
- data-stream

Messages sent to these topics are automatically consumed and logged to the console."# kafka" 
