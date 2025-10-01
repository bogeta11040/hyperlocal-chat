const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const sqlite3 = require('sqlite3').verbose();

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  },
  transports: ['websocket', 'polling'],
  pingTimeout: 60000,
  pingInterval: 25000
});

// Database setup
const db = new sqlite3.Database('./chat.db', (err) => {
  if (err) {
    console.error('Database error:', err);
  } else {
    console.log('Connected to SQLite database');
  }
});

// Create messages table
db.run(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id TEXT NOT NULL,
    text TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
  )
`, (err) => {
  if (err) {
    console.error('Error creating table:', err);
  } else {
    db.run(`CREATE INDEX IF NOT EXISTS idx_room_created ON messages(room_id, created_at)`);
  }
});

// Clean old messages (older than 24 hours) every hour
setInterval(() => {
  db.run(`DELETE FROM messages WHERE created_at < datetime('now', '-24 hours')`);
}, 3600000);

// Middleware
app.use(express.json());
app.use(express.static('public'));

// Health check endpoint for Cloud Run
app.get('/health', (req, res) => {
  res.status(200).send('OK');
});

// Helper function to calculate room ID
function getRoomId(lat, lon) {
  const gridLat = Math.floor(lat * 100) / 100;
  const gridLon = Math.floor(lon * 100) / 100;
  return `${gridLat},${gridLon}`;
}

// REST API: Get messages for a room
app.get('/api/messages/:roomId', (req, res) => {
  const { roomId } = req.params;
  
  db.all(
    `SELECT id, text, created_at FROM messages 
     WHERE room_id = ? 
     ORDER BY created_at ASC 
     LIMIT 100`,
    [roomId],
    (err, rows) => {
      if (err) {
        res.status(500).json({ error: 'Database error' });
      } else {
        res.json(rows);
      }
    }
  );
});

// REST API: Get room ID from coordinates
app.post('/api/room', (req, res) => {
  const { lat, lon } = req.body;
  
  if (!lat || !lon) {
    return res.status(400).json({ error: 'Coordinates required' });
  }
  
  const roomId = getRoomId(lat, lon);
  res.json({ roomId });
});

// WebSocket connection handling
io.on('connection', (socket) => {
  console.log('User connected:', socket.id);
  
  // Join a room
  socket.on('join_room', (roomId) => {
    socket.join(roomId);
    socket.roomId = roomId;
    console.log(`User ${socket.id} joined room ${roomId}`);
  });
  
  // Send message
  socket.on('send_message', (data) => {
    const { roomId, text } = data;
    
    if (!text || !roomId) return;
    
    // Save to database
    db.run(
      `INSERT INTO messages (room_id, text) VALUES (?, ?)`,
      [roomId, text],
      function(err) {
        if (err) {
          console.error('Error saving message:', err);
          return;
        }
        
        // Broadcast to all users in the room EXCEPT the sender
        const message = {
          id: this.lastID,
          text: text,
          created_at: new Date().toISOString()
        };
        
        socket.broadcast.to(roomId).emit('new_message', message);
      }
    );
  });
  
  // Disconnect
  socket.on('disconnect', () => {
    console.log('User disconnected:', socket.id);
  });
});

const PORT = process.env.PORT || 3000;
const HOST = '0.0.0.0';

server.listen(PORT, HOST, () => {
  console.log(`Server running on ${HOST}:${PORT}`);
});