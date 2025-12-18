const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto'); // For generating unique IDs

// Create HTTP server (needed for health checks or upgrades)
const server = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Chat Server is running');
});

// Create WebSocket Server
const wss = new WebSocket.Server({ server });

// State Management (In-Memory)
const clients = new Map(); // socket -> { username, color, isAlive }
const messageHistory = [];   // Public chat history (capped)
const privateMessages = [];  // Private message archive (capped)

const MAX_HISTORY = 50;
const MAX_PRIVATE_HISTORY = 200; // Global cap for demo purposes
const MAX_MSG_LENGTH = 500; // Truncate messages longer than this

const COLORS = [
    'bg-blue-500', 'bg-green-500', 'bg-purple-500', 
    'bg-pink-500', 'bg-indigo-500', 'bg-orange-500', 
    'bg-teal-500', 'bg-cyan-500'
];

// --- HEARTBEAT SYSTEM (Ping/Pong) ---
// Detects broken connections that didn't close gracefully
function noop() {}

function heartbeat() {
  this.isAlive = true;
}

const interval = setInterval(function ping() {
  wss.clients.forEach(function each(ws) {
    if (ws.isAlive === false) {
        console.log('Terminating inactive client');
        return ws.terminate();
    }
    
    ws.isAlive = false;
    ws.ping(); // Send Ping frame
  });
}, 30000); // Check every 30 seconds

wss.on('close', function close() {
  clearInterval(interval);
});

// --- BROADCAST HELPERS ---

function broadcast(data) {
    const message = JSON.stringify(data);
    wss.clients.forEach((client) => {
        if (client.readyState === WebSocket.OPEN) {
            client.send(message);
        }
    });
}

function broadcastUserList() {
    const users = Array.from(clients.values()).map(c => c.username);
    broadcast({ type: 'users', payload: users });
}

// --- CONNECTION HANDLER ---

wss.on('connection', (ws) => {
    console.log('Client connected');
    
    // Initialize Heartbeat
    ws.isAlive = true;
    ws.on('pong', heartbeat);

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            
            // Basic Input Validation
            if (data.payload && data.payload.text && data.payload.text.length > MAX_MSG_LENGTH) {
                data.payload.text = data.payload.text.substring(0, MAX_MSG_LENGTH) + '...';
            }

            switch (data.type) {
                case 'join':
                    // 1. Handle Username
                    let finalUsername = data.payload || 'Anonymous';
                    finalUsername = finalUsername.trim().substring(0, 20); // Cap username length
                    
                    let counter = 1;
                    const existingNames = new Set(Array.from(clients.values()).map(c => c.username));
                    while (existingNames.has(finalUsername)) {
                        finalUsername = `${data.payload} (${counter})`;
                        counter++;
                    }

                    const userColor = COLORS[Math.floor(Math.random() * COLORS.length)];
                    clients.set(ws, { username: finalUsername, color: userColor, isAlive: true });
                    
                    // 2. Personalize History (Public + User's DMs)
                    // Filter private messages where this user is sender OR receiver
                    const userDMs = privateMessages.filter(msg => 
                        msg.from === finalUsername || msg.to === finalUsername
                    );
                    
                    // Merge and Sort
                    const fullHistory = [...messageHistory, ...userDMs].sort((a, b) => a.timestamp - b.timestamp);
                    
                    // Send History to ONLY this user
                    ws.send(JSON.stringify({ type: 'history', payload: fullHistory }));
                    
                    // 3. Broadcast Join
                    broadcastUserList();
                    
                    const joinMsg = {
                        id: crypto.randomUUID(),
                        type: 'system',
                        text: `${finalUsername} joined the chat`,
                        timestamp: Date.now()
                    };
                    
                    // Optional: Don't store system join/leave in history to save space, but broadcast it
                    broadcast({ type: 'message', payload: joinMsg });
                    break;

                case 'message':
                    const clientData = clients.get(ws);
                    if (!clientData) return;

                    const newMsg = {
                        id: crypto.randomUUID(),
                        type: 'chat',
                        text: data.payload.text,
                        user: clientData.username,
                        color: clientData.color,
                        timestamp: Date.now()
                    };

                    messageHistory.push(newMsg);
                    if (messageHistory.length > MAX_HISTORY) messageHistory.shift();
                    
                    broadcast({ type: 'message', payload: newMsg });
                    break;

                case 'direct_message':
                    const senderData = clients.get(ws);
                    if (!senderData) return;
                    
                    const targetUsername = data.payload.to;
                    const directMsg = {
                        id: crypto.randomUUID(),
                        type: 'direct_message',
                        text: data.payload.text,
                        from: senderData.username,
                        to: targetUsername, 
                        color: senderData.color,
                        timestamp: Date.now()
                    };

                    // Store in memory so it persists on refresh
                    privateMessages.push(directMsg);
                    if (privateMessages.length > MAX_PRIVATE_HISTORY) privateMessages.shift();

                    // Find target socket
                    let targetWs = null;
                    for (const [clientWs, clientInfo] of clients.entries()) {
                        if (clientInfo.username === targetUsername) {
                            targetWs = clientWs;
                            break;
                        }
                    }

                    // Send to Target
                    if (targetWs && targetWs.readyState === WebSocket.OPEN) {
                        targetWs.send(JSON.stringify({ type: 'message', payload: directMsg }));
                    }
                    
                    // Echo back to Sender (always, even if target offline, so they have record)
                    ws.send(JSON.stringify({ type: 'message', payload: directMsg }));
                    
                    if (!targetWs || targetWs.readyState !== WebSocket.OPEN) {
                        ws.send(JSON.stringify({
                            type: 'message',
                            payload: {
                                id: crypto.randomUUID(),
                                type: 'system',
                                text: `User "${targetUsername}" is offline. They will see this message if they reconnect soon.`,
                                timestamp: Date.now()
                            }
                        }));
                    }
                    break;

                case 'typing':
                    const typingUser = clients.get(ws);
                    if (!typingUser) return;
                    
                    const typingMsg = JSON.stringify({
                        type: 'typing',
                        payload: {
                            user: typingUser.username,
                            isTyping: data.payload.isTyping
                        }
                    });

                    wss.clients.forEach((client) => {
                        if (client !== ws && client.readyState === WebSocket.OPEN) {
                            client.send(typingMsg);
                        }
                    });
                    break;
            }
        } catch (error) {
            console.error('Invalid message format:', error);
        }
    });

    ws.on('close', () => {
        const clientData = clients.get(ws);
        if (clientData) {
            clients.delete(ws);
            broadcastUserList();
            
            const leaveMsg = {
                id: crypto.randomUUID(),
                type: 'system',
                text: `${clientData.username} left the chat`,
                timestamp: Date.now()
            };
            broadcast({ type: 'message', payload: leaveMsg });
        }
    });
});

// Use process.env.PORT for Render, fallback to 8080 for local
const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
    console.log(`Chat server running on port ${PORT}`);
});