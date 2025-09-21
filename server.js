const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const mediasoup = require('mediasoup');
const cors = require('cors');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = socketIo(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

app.use(cors());
app.use(express.static('public'));
app.use(express.json());

// MediaSoup configuration
const config = {
  listenIp: '192.168.80.65',
  listenPort: 3000,
  mediasoup: {
    numWorkers: 4,
    worker: {
      rtcMinPort: 10000,
      rtcMaxPort: 10100,
      logLevel: 'warn',
      logTags: [
        'info',
        'ice',
        'dtls',
        'rtp',
        'srtp',
        'rtcp',
      ],
    },
    router: {
      mediaCodecs: [
        {
          kind: 'video',
          mimeType: 'video/AV1',
          clockRate: 90000,
          parameters: {
            'profile-id': 0
          }
        },
        {
          kind: 'audio',
          mimeType: 'audio/opus',
          clockRate: 48000,
          channels: 2
        }
      ]
    },
    webRtcTransport: {
      listenIps: [
        {
          ip: '192.168.80.65',
          announcedIp: null,
        }
      ],
      maxIncomingBitrate: 1500000,
      initialAvailableOutgoingBitrate: 1000000,
    }
  }
};

// Global variables
let workers = [];
let nextMediasoupWorkerIdx = 0;
let router;
let broadcaster = null;
let receivers = new Map();

// Layer management for AV1 L1T3
const layerConfig = {
  L1T3: {
    spatialLayers: 1,
    temporalLayers: 3,
    layers: [
      { spatialLayer: 0, temporalLayer: 0 }, // Base layer
      { spatialLayer: 0, temporalLayer: 1 }, // Medium layer
      { spatialLayer: 0, temporalLayer: 2 }  // High layer
    ]
  }
};

// Initialize MediaSoup
async function initializeMediaSoup() {
  console.log('Initializing MediaSoup...');
  
  // Create workers
  for (let i = 0; i < config.mediasoup.numWorkers; i++) {
    const worker = await mediasoup.createWorker({
      logLevel: config.mediasoup.worker.logLevel,
      logTags: config.mediasoup.worker.logTags,
      rtcMinPort: config.mediasoup.worker.rtcMinPort,
      rtcMaxPort: config.mediasoup.worker.rtcMaxPort,
    });

    worker.on('died', () => {
      console.error('MediaSoup worker died, exiting in 2 seconds... [pid:%d]', worker.pid);
      setTimeout(() => process.exit(1), 2000);
    });

    workers.push(worker);
  }

  // Create router
  const worker = getNextWorker();
  router = await worker.createRouter({
    mediaCodecs: config.mediasoup.router.mediaCodecs
  });

  console.log('MediaSoup initialized successfully');
}

function getNextWorker() {
  const worker = workers[nextMediasoupWorkerIdx];
  if (++nextMediasoupWorkerIdx === workers.length) {
    nextMediasoupWorkerIdx = 0;
  }
  return worker;
}

// Create WebRTC transport
async function createWebRtcTransport() {
  const transport = await router.createWebRtcTransport({
    listenIps: config.mediasoup.webRtcTransport.listenIps,
    enableUdp: true,
    enableTcp: true,
    preferUdp: true,
    maxIncomingBitrate: config.mediasoup.webRtcTransport.maxIncomingBitrate,
    initialAvailableOutgoingBitrate: config.mediasoup.webRtcTransport.initialAvailableOutgoingBitrate,
  });

  transport.on('dtlsstatechange', (dtlsState) => {
    if (dtlsState === 'closed') {
      transport.close();
    }
  });

  return transport;
}

// Adaptive layer selection based on receiver capabilities
function selectLayerForReceiver(receiverId, receiverCapabilities) {
  // Simple adaptive logic - in production, you'd consider:
  // - Network conditions
  // - Device capabilities
  // - Bandwidth availability
  // - CPU usage
  
  const receivers_count = receivers.size;
  
  if (receivers_count <= 2) {
    // Few receivers, give high quality
    return { spatialLayer: 0, temporalLayer: 2 };
  } else if (receivers_count <= 5) {
    // Medium load, give medium quality
    return { spatialLayer: 0, temporalLayer: 1 };
  } else {
    // High load, give base quality
    return { spatialLayer: 0, temporalLayer: 0 };
  }
}

// Socket.IO connection handling
io.on('connection', (socket) => {
  console.log('Client connected:', socket.id);

  socket.on('join-as-broadcaster', async (callback) => {
    try {
      if (broadcaster) {
        callback({ error: 'Broadcaster already exists' });
        return;
      }

      const transport = await createWebRtcTransport();
      
      broadcaster = {
        id: socket.id,
        transport: transport,
        producer: null
      };

      callback({
        id: socket.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters
      });

      console.log('Broadcaster joined:', socket.id);
    } catch (error) {
      console.error('Error joining as broadcaster:', error);
      callback({ error: error.message });
    }
  });

  socket.on('join-as-receiver', async (callback) => {
    try {
      const transport = await createWebRtcTransport();
      
      const receiver = {
        id: socket.id,
        transport: transport,
        consumer: null,
        selectedLayer: null
      };

      receivers.set(socket.id, receiver);

      callback({
        id: socket.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters,
        rtpCapabilities: router.rtpCapabilities
      });

      console.log('Receiver joined:', socket.id);
    } catch (error) {
      console.error('Error joining as receiver:', error);
      callback({ error: error.message });
    }
  });

  socket.on('connect-transport', async (data, callback) => {
    try {
      const { dtlsParameters } = data;
      
      if (broadcaster && broadcaster.id === socket.id) {
        await broadcaster.transport.connect({ dtlsParameters });
      } else if (receivers.has(socket.id)) {
        await receivers.get(socket.id).transport.connect({ dtlsParameters });
      }
      
      callback({ success: true });
    } catch (error) {
      console.error('Error connecting transport:', error);
      callback({ error: error.message });
    }
  });

  socket.on('produce', async (data, callback) => {
    try {
      if (!broadcaster || broadcaster.id !== socket.id) {
        callback({ error: 'Not authorized to produce' });
        return;
      }

      const { kind, rtpParameters } = data;
      
      // Configure AV1 L1T3 parameters
      if (kind === 'video') {
        // Ensure AV1 codec and L1T3 configuration
        rtpParameters.encodings = [{
          scalabilityMode: 'L1T3',
          maxBitrate: 1000000
        }];
      }

      const producer = await broadcaster.transport.produce({
        kind,
        rtpParameters
      });

      broadcaster.producer = producer;

      producer.on('transportclose', () => {
        console.log('Producer transport closed');
        producer.close();
      });

      callback({
        id: producer.id,
        kind: producer.kind
      });

      // Notify all receivers that stream is available
      socket.broadcast.emit('stream-available', {
        producerId: producer.id,
        kind: producer.kind
      });

      console.log('Producer created:', producer.id, 'Kind:', kind);
    } catch (error) {
      console.error('Error producing:', error);
      callback({ error: error.message });
    }
  });

  socket.on('consume', async (data, callback) => {
    try {
      if (!receivers.has(socket.id)) {
        callback({ error: 'Not authorized to consume' });
        return;
      }

      if (!broadcaster || !broadcaster.producer) {
        callback({ error: 'No stream available' });
        return;
      }

      const receiver = receivers.get(socket.id);
      const { rtpCapabilities } = data;

      if (!router.canConsume({
        producerId: broadcaster.producer.id,
        rtpCapabilities
      })) {
        callback({ error: 'Cannot consume' });
        return;
      }

      // Select appropriate layer for this receiver
      const selectedLayer = selectLayerForReceiver(socket.id, rtpCapabilities);
      receiver.selectedLayer = selectedLayer;

      const consumer = await receiver.transport.consume({
        producerId: broadcaster.producer.id,
        rtpCapabilities,
        paused: true,
        preferredLayers: selectedLayer
      });

      receiver.consumer = consumer;

      consumer.on('transportclose', () => {
        console.log('Consumer transport closed');
      });

      consumer.on('producerclose', () => {
        console.log('Consumer producer closed');
        socket.emit('producer-closed');
      });

      // Set layer preferences for AV1 L1T3
      await consumer.setPreferredLayers(selectedLayer);

      callback({
        id: consumer.id,
        producerId: broadcaster.producer.id,
        kind: consumer.kind,
        rtpParameters: consumer.rtpParameters,
        selectedLayer: selectedLayer
      });

      console.log('Consumer created:', consumer.id, 'Layer:', selectedLayer);
    } catch (error) {
      console.error('Error consuming:', error);
      callback({ error: error.message });
    }
  });

  socket.on('resume-consumer', async (callback) => {
    try {
      if (receivers.has(socket.id)) {
        const receiver = receivers.get(socket.id);
        if (receiver.consumer) {
          await receiver.consumer.resume();
          callback({ success: true });
        }
      }
    } catch (error) {
      console.error('Error resuming consumer:', error);
      callback({ error: error.message });
    }
  });

  socket.on('get-stats', async (callback) => {
    try {
      let stats = {};
      
      if (broadcaster && broadcaster.id === socket.id && broadcaster.producer) {
        stats.producer = await broadcaster.producer.getStats();
      }
      
      if (receivers.has(socket.id)) {
        const receiver = receivers.get(socket.id);
        if (receiver.consumer) {
          stats.consumer = await receiver.consumer.getStats();
          stats.selectedLayer = receiver.selectedLayer;
        }
      }
      
      callback({ stats });
    } catch (error) {
      console.error('Error getting stats:', error);
      callback({ error: error.message });
    }
  });

  socket.on('disconnect', () => {
    console.log('Client disconnected:', socket.id);
    
    if (broadcaster && broadcaster.id === socket.id) {
      if (broadcaster.producer) {
        broadcaster.producer.close();
      }
      broadcaster.transport.close();
      broadcaster = null;
      
      // Notify all receivers that stream ended
      socket.broadcast.emit('stream-ended');
    }
    
    if (receivers.has(socket.id)) {
      const receiver = receivers.get(socket.id);
      if (receiver.consumer) {
        receiver.consumer.close();
      }
      receiver.transport.close();
      receivers.delete(socket.id);
    }
  });
});

// API endpoints
app.get('/api/router-capabilities', (req, res) => {
  res.json({
    rtpCapabilities: router.rtpCapabilities
  });
});

app.get('/api/stats', async (req, res) => {
  try {
    const stats = {
      broadcaster: broadcaster ? {
        id: broadcaster.id,
        hasProducer: !!broadcaster.producer
      } : null,
      receivers: Array.from(receivers.entries()).map(([id, receiver]) => ({
        id,
        hasConsumer: !!receiver.consumer,
        selectedLayer: receiver.selectedLayer
      })),
      totalReceivers: receivers.size
    };
    
    res.json(stats);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Start server
async function startServer() {
  try {
    await initializeMediaSoup();
    
    server.listen(config.listenPort, config.listenIp, () => {
      console.log(`SFU Server running on http://${config.listenIp}:${config.listenPort}`);
      console.log('MediaSoup AV1 L1T3 SFU ready for connections');
    });
  } catch (error) {
    console.error('Failed to start server:', error);
    process.exit(1);
  }
}

startServer();