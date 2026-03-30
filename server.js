/**
 * NearChat - Geo-matched anonymous chat server
 * Stack: Node.js + Express + Socket.io
 * 
 * HOW TO RUN:
 *   npm install express socket.io
 *   node server.js
 *   Open http://localhost:3000
 */

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" }
});

const PORT = process.env.PORT || 3000;

// Serve the frontend
app.use(express.static(path.join(__dirname)));

// ─── State ────────────────────────────────────────────────────────────────────

/** waiting pool: Map<socketId, { socket, lat, lon, joinedAt }> */
const waitingPool = new Map();

/** active rooms: Map<roomId, { users: [socketId, socketId] }> */
const activeRooms = new Map();

/** socketId → roomId */
const socketToRoom = new Map();

// ─── Geo helpers ──────────────────────────────────────────────────────────────

function haversineKm(lat1, lon1, lat2, lon2) {
  const R = 6371;
  const dLat = ((lat2 - lat1) * Math.PI) / 180;
  const dLon = ((lon2 - lon1) * Math.PI) / 180;
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos((lat1 * Math.PI) / 180) *
      Math.cos((lat2 * Math.PI) / 180) *
      Math.sin(dLon / 2) ** 2;
  return R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function getRadiusForAge(joinedAt) {
  const ageMs = Date.now() - joinedAt;
  if (ageMs < 30_000) return 80;    // 0–30s  → 80 km  (~1 hr drive)
  if (ageMs < 60_000) return 160;   // 30–60s → 160 km
  return 500;                        // 60s+   → 500 km
}

// ─── Matchmaking ──────────────────────────────────────────────────────────────

function tryMatch(newEntry) {
  const myRadius = getRadiusForAge(newEntry.joinedAt);

  for (const [otherId, other] of waitingPool) {
    if (otherId === newEntry.socket.id) continue;

    const dist = haversineKm(newEntry.lat, newEntry.lon, other.lat, other.lon);
    const maxRadius = Math.max(myRadius, getRadiusForAge(other.joinedAt));

    if (dist <= maxRadius) {
      // Match found!
      waitingPool.delete(newEntry.socket.id);
      waitingPool.delete(otherId);

      const roomId = `room_${Date.now()}_${Math.random().toString(36).slice(2)}`;
      activeRooms.set(roomId, { users: [newEntry.socket.id, otherId] });
      socketToRoom.set(newEntry.socket.id, roomId);
      socketToRoom.set(otherId, roomId);

      newEntry.socket.join(roomId);
      other.socket.join(roomId);

      const distLabel = dist < 1 ? "less than 1 km" : `~${Math.round(dist)} km`;

      io.to(roomId).emit("matched", { roomId, distLabel });
      console.log(`[match] ${newEntry.socket.id} ↔ ${otherId}  dist=${distLabel}  room=${roomId}`);
      return true;
    }
  }
  return false;
}

// Re-run matchmaking periodically for waiting users (radius widens over time)
setInterval(() => {
  for (const [, entry] of waitingPool) {
    if (tryMatch(entry)) break; // one match per tick is enough
  }
}, 5000);

// ─── Socket events ────────────────────────────────────────────────────────────

io.on("connection", (socket) => {
  console.log(`[connect] ${socket.id}`);

  // Client sends their location and wants to find a match
  socket.on("find_match", ({ lat, lon }) => {
    if (socketToRoom.has(socket.id)) return; // already in a room

    const entry = { socket, lat, lon, joinedAt: Date.now() };
    waitingPool.set(socket.id, entry);

    // Send radius updates to client
    const radiusTimer = setInterval(() => {
      if (!waitingPool.has(socket.id)) { clearInterval(radiusTimer); return; }
      const r = getRadiusForAge(entry.joinedAt);
      socket.emit("radius_update", { radiusKm: r });
    }, 5000);

    socket.emit("radius_update", { radiusKm: 80 });
    tryMatch(entry);
  });

  // Chat message
  socket.on("message", ({ text }) => {
    const roomId = socketToRoom.get(socket.id);
    if (!roomId) return;
    const safeText = text.slice(0, 500); // cap length
    socket.to(roomId).emit("message", { text: safeText });
  });

  // Typing indicator
  socket.on("typing", ({ isTyping }) => {
    const roomId = socketToRoom.get(socket.id);
    if (roomId) socket.to(roomId).emit("typing", { isTyping });
  });

  // Skip — end current chat and go back to matching
  socket.on("skip", () => {
    leaveRoom(socket, "skipped");
    socket.emit("reset"); // tell client to restart
  });

  // Report — same as skip for now, flagged server-side
  socket.on("report", ({ reason }) => {
    const roomId = socketToRoom.get(socket.id);
    console.warn(`[report] ${socket.id} reported in ${roomId}: ${reason}`);
    leaveRoom(socket, "reported");
    socket.emit("reset");
  });

  socket.on("disconnect", () => {
    waitingPool.delete(socket.id);
    leaveRoom(socket, "disconnected");
    console.log(`[disconnect] ${socket.id}`);
  });
});

function leaveRoom(socket, reason) {
  const roomId = socketToRoom.get(socket.id);
  if (!roomId) return;

  socket.to(roomId).emit("partner_left", { reason });
  socket.leave(roomId);

  const room = activeRooms.get(roomId);
  if (room) {
    room.users.forEach((uid) => socketToRoom.delete(uid));
    activeRooms.delete(roomId);
  }
  socketToRoom.delete(socket.id);
}

// ─── Start ────────────────────────────────────────────────────────────────────

server.listen(PORT, () => {
  console.log(`NearChat running at http://localhost:${PORT}`);
});
