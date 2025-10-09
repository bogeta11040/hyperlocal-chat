const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Pool } = require('pg');
const fetch = require('node-fetch');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  },
  transports: ['polling', 'websocket'],
  pingTimeout: 60000,
  pingInterval: 25000
});

// PostgreSQL connection
const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL ? { rejectUnauthorized: false } : false
});

// Initialize database
(async () => {
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS messages (
        id SERIAL PRIMARY KEY,
        room_id TEXT NOT NULL,
        text TEXT NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
      )
    `);
    await pool.query(`
      CREATE INDEX IF NOT EXISTS idx_room_created 
      ON messages(room_id, created_at)
    `);
    console.log('✅ Database connected and ready');
  } catch (err) {
    console.error('❌ Database error:', err);
  }
})();

// Clean old messages every hour
setInterval(async () => {
  try {
    const result = await pool.query(
      `DELETE FROM messages WHERE created_at < NOW() - INTERVAL '24 hours'`
    );
    console.log(`🗑️ Cleaned ${result.rowCount} old messages`);
  } catch (err) {
    console.error('Cleanup error:', err);
  }
}, 3600000);

// Middleware
app.use(express.json());
app.use(express.static('public'));

// Health check
app.get('/health', (req, res) => {
  res.status(200).json({ status: 'ok', time: new Date().toISOString() });
});

// Helper function
function getRoomId(lat, lon) {
  const gridLat = Math.floor(lat * 100) / 100;
  const gridLon = Math.floor(lon * 100) / 100;
  return `${gridLat},${gridLon}`;
}

// REST API: Get messages for a room
app.get('/api/messages/:roomId', async (req, res) => {
  const { roomId } = req.params;
  console.log(`📥 Fetching messages for room: ${roomId}`);
  
  try {
    const result = await pool.query(
      `SELECT id, text, created_at FROM messages 
       WHERE room_id = $1 
       ORDER BY created_at ASC 
       LIMIT 100`,
      [roomId]
    );
    console.log(`✅ Found ${result.rows.length} messages`);
    res.json(result.rows);
  } catch (err) {
    console.error('Database error:', err);
    res.status(500).json({ error: 'Database error' });
  }
});

// REST API: Get room ID from coordinates
app.post('/api/room', (req, res) => {
  const { lat, lon } = req.body;
  
  if (!lat || !lon) {
    return res.status(400).json({ error: 'Coordinates required' });
  }
  
  const roomId = getRoomId(lat, lon);
  console.log(`📍 Location: ${lat}, ${lon} → Room: ${roomId}`);
  res.json({ roomId });
});

// REST API: Reverse geocoding
app.post('/api/geocode', async (req, res) => {
  const { lat, lon } = req.body;
  
  if (!lat || !lon) {
    return res.status(400).json({ error: 'Coordinates required' });
  }
  
  try {
    console.log(`🌍 Geocoding: ${lat}, ${lon}`);
    
    const response = await fetch(
      `https://nominatim.openstreetmap.org/reverse?format=json&lat=${lat}&lon=${lon}&zoom=18&addressdetails=1`,
      {
        headers: {
          'User-Agent': 'HyperlocalChat/1.0',
          'Accept-Language': 'en'
        }
      }
    );
    
    if (!response.ok) {
      throw new Error(`Geocoding API error: ${response.status}`);
    }
    
    const data = await response.json();
    
    let locationName = 'Unknown Location';
    if (data.address) {
      locationName = data.address.road || 
                     data.address.neighbourhood || 
                     data.address.suburb ||
                     data.address.city ||
                     data.address.town ||
                     data.address.village ||
                     'Unknown Location';
    }
    
    console.log(`✅ Location name: ${locationName}`);
    res.json({ locationName });
  } catch (err) {
    console.error('Geocoding error:', err);
    res.json({ locationName: 'Unknown Location' });
  }
});

// WebSocket connection handling
io.on('connection', (socket) => {
  console.log('🔌 User connected:', socket.id);
  
  socket.on('join_room', (roomId) => {
    socket.join(roomId);
    socket.roomId = roomId;
    console.log(`👤 ${socket.id} joined room ${roomId}`);
    
    const roomSize = io.sockets.adapter.rooms.get(roomId)?.size || 0;
    console.log(`👥 Room ${roomId} has ${roomSize} users`);
  });
  
  socket.on('send_message', async (data) => {
    const { roomId, text } = data;
    
    if (!text || !roomId) {
      console.log('❌ Invalid message data');
      return;
    }
    
    console.log(`💬 Message in ${roomId}: ${text}`);
    
    try {
      const result = await pool.query(
        `INSERT INTO messages (room_id, text) 
         VALUES ($1, $2) 
         RETURNING id, created_at`,
        [roomId, text]
      );
      
      const message = {
        id: result.rows[0].id,
        text: text,
        created_at: result.rows[0].created_at
      };
      
      socket.broadcast.to(roomId).emit('new_message', message);
      console.log(`✅ Message saved and broadcast to room ${roomId}`);
      
    } catch (err) {
      console.error('❌ Error saving message:', err);
    }
  });
  
  socket.on('disconnect', () => {
    console.log('🔌 User disconnected:', socket.id);
  });
});

const PORT = process.env.PORT || 3000;
const HOST = '0.0.0.0';

server.listen(PORT, HOST, () => {
  console.log(`🚀 Server running on ${HOST}:${PORT}`);
});