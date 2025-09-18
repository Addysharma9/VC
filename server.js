const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');

// Use Railway's PORT or default to 8080
const PORT = process.env.PORT || 8080;

const wss = new WebSocket.Server({ 
  port: PORT,
  host: '0.0.0.0'  // Listen on all interfaces for cloud deployment
});

let waitingUsers = [];
let rooms = new Map();
let userConnections = new Map(); // Track user connections

console.log('🚀 WebRTC Signaling Server Starting...');
console.log(`📡 Server listening on port: ${PORT}`);
console.log('🌍 Ready for global connections!');

wss.on('connection', (ws, request) => {
  const clientIP = request.headers['x-forwarded-for'] || request.socket.remoteAddress;
  console.log('🔌 New client connected from:', clientIP);
  console.log('📊 Total connections:', wss.clients.size);

  // Health check endpoint response
  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message.toString());
      console.log('📥 Received:', data.type, 'from user:', data.user_id?.substring(0, 8));

      switch (data.type) {
        case 'ping':
          ws.send(JSON.stringify({ type: 'pong', timestamp: Date.now() }));
          break;

        case 'join':
          ws.userId = data.user_id;
          userConnections.set(data.user_id, ws);
          console.log('✅ User joined:', data.user_id.substring(0, 8));
          
          ws.send(JSON.stringify({
            type: 'joined',
            user_id: data.user_id,
            message: 'Connected to global signaling server',
            server_time: new Date().toISOString()
          }));
          break;

        case 'find_peer':
          console.log('🔍 Finding peer for:', data.user_id.substring(0, 8));
          handleFindPeer(ws, data);
          break;

        case 'offer':
        case 'answer':
        case 'candidate':
          console.log('📡 Relaying', data.type, 'for room:', data.room_id?.substring(0, 8));
          forwardToRoom(data.room_id, data, ws);
          break;

        case 'bye':
          console.log('👋 User leaving room:', data.room_id?.substring(0, 8));
          handleBye(data.room_id, ws);
          break;

        default:
          console.log('❓ Unknown message type:', data.type);
      }
    } catch (error) {
      console.error('❌ Error parsing message:', error.message);
    }
  });

  ws.on('close', (code, reason) => {
    console.log('📞 Client disconnected. Code:', code);
    
    // Clean up user from all tracking
    if (ws.userId) {
      userConnections.delete(ws.userId);
      waitingUsers = waitingUsers.filter(user => user.userId !== ws.userId);
    }
    
    console.log('📊 Remaining connections:', wss.clients.size - 1);
    console.log('👥 Waiting users:', waitingUsers.length);
  });

  ws.on('error', (error) => {
    console.error('❌ WebSocket error:', error.message);
  });

  // Keep connection alive with ping/pong
  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
    } else {
      clearInterval(pingInterval);
    }
  }, 30000);

  ws.on('pong', () => {
    console.log('💓 Pong received from client');
  });
});

function handleFindPeer(ws, data) {
  // Remove user from waiting list if already there
  waitingUsers = waitingUsers.filter(user => user.userId !== data.user_id);
  
  console.log('🔍 Current waiting users:', waitingUsers.length);
  
  if (waitingUsers.length > 0) {
    const peer = waitingUsers.shift();
    const roomId = uuidv4();
    
    console.log('🎯 Matching users in room:', roomId.substring(0, 8));
    
    // Create room
    rooms.set(roomId, [
      { ws, userId: data.user_id },
      { ws: peer.ws, userId: peer.userId }
    ]);
    
    // Notify both users
    const initiatorMessage = {
      type: 'peer_found',
      room_id: roomId,
      initiator: true,
      peer_info: { userId: peer.userId.substring(0, 8) }
    };
    
    const receiverMessage = {
      type: 'peer_found',
      room_id: roomId,
      initiator: false,
      peer_info: { userId: data.user_id.substring(0, 8) }
    };
    
    ws.send(JSON.stringify(initiatorMessage));
    peer.ws.send(JSON.stringify(receiverMessage));
    
    console.log('✅ Match successful!');
    
  } else {
    // Add to waiting list
    waitingUsers.push({ ws, userId: data.user_id });
    console.log('⏳ Added to waiting list. Total waiting:', waitingUsers.length);
    
    ws.send(JSON.stringify({
      type: 'waiting',
      message: 'Searching for peers globally...',
      queue_position: waitingUsers.length
    }));
  }
}

function forwardToRoom(roomId, data, sender) {
  const room = rooms.get(roomId);
  if (room) {
    room.forEach(participant => {
      if (participant.ws !== sender && participant.ws.readyState === WebSocket.OPEN) {
        participant.ws.send(JSON.stringify(data));
      }
    });
  } else {
    console.log('❌ Room not found:', roomId?.substring(0, 8));
  }
}

function handleBye(roomId, ws) {
  const room = rooms.get(roomId);
  if (room) {
    console.log('👋 Notifying room participants about disconnect');
    room.forEach(participant => {
      if (participant.ws !== ws && participant.ws.readyState === WebSocket.OPEN) {
        participant.ws.send(JSON.stringify({ type: 'bye' }));
      }
    });
    rooms.delete(roomId);
    console.log('🗑️ Room deleted:', roomId?.substring(0, 8));
  }
}

// Global error handler
wss.on('error', (error) => {
  console.error('❌ Server error:', error);
});

// Graceful shutdown
process.on('SIGTERM', () => {
  console.log('📴 Shutting down gracefully...');
  wss.close(() => {
    process.exit(0);
  });
});

console.log('✅ Global WebRTC Signaling Server is running!');
console.log('🌍 Ready to connect users worldwide!');
