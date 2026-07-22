const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");
const { randomUUID } = require("crypto");

const app = express();
app.use(cors());

const DISCONNECT_GRACE_MS = 60 * 1000;
const MAX_SOCKET_PAYLOAD_BYTES = 8 * 1024 * 1024;

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: MAX_SOCKET_PAYLOAD_BYTES,
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
});

// waiting queue: array of { socketId, username, photoData }
const waitingQueue = [];

// active rooms: room state including users, usernames, photos, and optional reveal timer
const activeRooms = new Map();

// socket -> roomId mapping
const socketToRoom = new Map();

const MAX_HISTORY_MESSAGES = 200;

function findRoom(socketId) {
  return socketToRoom.get(socketId) || null;
}

function trimHistory(room) {
  if (!room?.messageHistory) return;
  if (room.messageHistory.length <= MAX_HISTORY_MESSAGES) return;
  room.messageHistory.splice(
    0,
    room.messageHistory.length - MAX_HISTORY_MESSAGES,
  );
}

function buildMessageHistoryForSocket(room, socketId) {
  const partnerSocketId = room.users.find((uid) => uid !== socketId) || null;

  return (room.messageHistory || []).map((item) => {
    if (item?.type === "photo_reveal") {
      return {
        type: "photo_reveal",
        myPhoto: room.photos[socketId] || null,
        partnerPhoto: partnerSocketId
          ? room.photos[partnerSocketId] || null
          : null,
        timestamp: item.timestamp,
      };
    }

    return item;
  });
}

function removeWaitingEntry(socketId) {
  const existingIdx = waitingQueue.findIndex((u) => u.socketId === socketId);
  if (existingIdx !== -1) waitingQueue.splice(existingIdx, 1);
}

function takeNextWaitingPartner(currentSocketId) {
  while (waitingQueue.length > 0) {
    const partner = waitingQueue.shift();
    const partnerSocket = io.sockets.sockets.get(partner.socketId);

    // Skip if: socket doesn't exist, is the current user, or already in a room
    if (!partnerSocket) continue;
    if (partner.socketId === currentSocketId) continue;
    if (socketToRoom.has(partner.socketId)) continue;

    return partner;
  }

  return null;
}

io.on("connection", (socket) => {
  console.log(`[connect] ${socket.id}`);

  // ── Join the waiting queue ──────────────────────────────────────────────────
  socket.on("find_chat", ({ username, photoData }) => {
    // Remove any previous queue entry for this socket (safety)
    removeWaitingEntry(socket.id);

    // If someone is already waiting, pair them
    const partner = takeNextWaitingPartner(socket.id);
    if (partner) {
      // Verify partner socket still exists and is valid
      const partnerSocket = io.sockets.sockets.get(partner.socketId);
      if (!partnerSocket || socketToRoom.has(partner.socketId)) {
        // Partner became stale; add current user to queue and continue
        waitingQueue.push({
          socketId: socket.id,
          username,
          photoData:
            typeof photoData === "string" && photoData.length > 0
              ? photoData
              : null,
        });
        socket.emit("waiting");
        console.log(`[queue] ${username} is waiting (partner stale)`);
        return;
      }

      const roomId = `room_${socket.id}_${partner.socketId}`;
      const socketResumeToken = randomUUID();
      const partnerResumeToken = randomUUID();
      const userPhotos = {
        [socket.id]:
          typeof photoData === "string" && photoData.length > 0
            ? photoData
            : null,
        [partner.socketId]:
          typeof partner.photoData === "string" && partner.photoData.length > 0
            ? partner.photoData
            : null,
      };
      const bothHavePhotos = Boolean(
        userPhotos[socket.id] && userPhotos[partner.socketId],
      );
      const chatMode = bothHavePhotos ? "photo_reveal" : "regular";
      const revealAt = bothHavePhotos ? Date.now() + 1 * 60 * 1000 : null;

      activeRooms.set(roomId, {
        users: [socket.id, partner.socketId],
        usernames: {
          [socket.id]: username,
          [partner.socketId]: partner.username,
        },
        photos: userPhotos,
        chatMode,
        revealAt,
        revealTimerId: null,
        photosRevealed: false,
        resumeTokens: {
          [socket.id]: socketResumeToken,
          [partner.socketId]: partnerResumeToken,
        },
        disconnectTimers: {},
        messageHistory: [],
      });

      socketToRoom.set(socket.id, roomId);
      socketToRoom.set(partner.socketId, roomId);

      socket.join(roomId);
      io.sockets.sockets.get(partner.socketId)?.join(roomId);

      // Notify both users
      io.to(socket.id).emit("chat_started", {
        roomId,
        resumeToken: socketResumeToken,
        myUsername: username,
        partnerUsername: partner.username,
        chatMode,
        revealAt,
        myHasPhoto: Boolean(userPhotos[socket.id]),
        partnerHasPhoto: Boolean(userPhotos[partner.socketId]),
      });
      io.to(partner.socketId).emit("chat_started", {
        roomId,
        resumeToken: partnerResumeToken,
        myUsername: partner.username,
        partnerUsername: username,
        chatMode,
        revealAt,
        myHasPhoto: Boolean(userPhotos[partner.socketId]),
        partnerHasPhoto: Boolean(userPhotos[socket.id]),
      });

      if (chatMode === "photo_reveal") {
        startRevealTimer(roomId);
      }

      console.log(`[pair] ${username} <-> ${partner.username} in ${roomId}`);
    } else {
      // Nobody waiting — add to queue
      waitingQueue.push({
        socketId: socket.id,
        username,
        photoData:
          typeof photoData === "string" && photoData.length > 0
            ? photoData
            : null,
      });
      socket.emit("waiting");
      console.log(`[queue] ${username} is waiting`);
    }
  });

  // ── Send a message ──────────────────────────────────────────────────────────
  socket.on("send_message", ({ message }) => {
    const roomId = findRoom(socket.id);
    if (!roomId) return;

    const room = activeRooms.get(roomId);
    if (!room) return;

    const senderUsername = room.usernames[socket.id];
    const messagePayload = {
      from: senderUsername,
      message,
      timestamp: Date.now(),
    };

    room.messageHistory.push(messagePayload);
    trimHistory(room);

    io.to(roomId).emit("receive_message", messagePayload);
  });

  // ── Typing indicators ────────────────────────────────────────────────────
  socket.on("typing", () => {
    const roomId = findRoom(socket.id);
    if (!roomId) return;
    socket.to(roomId).emit("partner_typing");
  });

  socket.on("stop_typing", () => {
    const roomId = findRoom(socket.id);
    if (!roomId) return;
    socket.to(roomId).emit("partner_stop_typing");
  });

  // ── End chat ────────────────────────────────────────────────────────────────
  socket.on("end_chat", () => {
    handleEndChat(socket.id);
  });

  // ── Resume chat after temporary disconnect ────────────────────────────────
  socket.on("resume_chat", ({ roomId, resumeToken }) => {
    if (typeof roomId !== "string" || typeof resumeToken !== "string") {
      socket.emit("resume_failed", { reason: "Invalid resume parameters" });
      return;
    }

    const room = activeRooms.get(roomId);
    if (!room) {
      console.log(`[resume] Room ${roomId} not found - session expired`);
      socket.emit("resume_failed", { reason: "Room not found" });
      return;
    }

    const previousSocketId = Object.keys(room.resumeTokens).find(
      (sid) => room.resumeTokens[sid] === resumeToken,
    );

    if (!previousSocketId) {
      console.log(`[resume] Invalid resume token for room ${roomId}`);
      socket.emit("resume_failed", { reason: "Invalid resume token" });
      return;
    }

    if (room.disconnectTimers[previousSocketId]) {
      clearTimeout(room.disconnectTimers[previousSocketId]);
      delete room.disconnectTimers[previousSocketId];
    }

    if (previousSocketId !== socket.id) {
      const previousUsername = room.usernames[previousSocketId];
      const previousPhoto = room.photos[previousSocketId];
      const previousToken = room.resumeTokens[previousSocketId];

      room.users = room.users.map((uid) =>
        uid === previousSocketId ? socket.id : uid,
      );

      room.usernames[socket.id] = previousUsername;
      room.photos[socket.id] = previousPhoto;
      room.resumeTokens[socket.id] = previousToken;

      delete room.usernames[previousSocketId];
      delete room.photos[previousSocketId];
      delete room.resumeTokens[previousSocketId];

      socketToRoom.delete(previousSocketId);
      io.sockets.sockets.get(previousSocketId)?.leave(roomId);
    }

    socketToRoom.set(socket.id, roomId);
    socket.join(roomId);

    const partnerSocketId = room.users.find((uid) => uid !== socket.id) || null;
    const partnerUsername = partnerSocketId
      ? room.usernames[partnerSocketId] || "Stranger"
      : "Stranger";

    socket.emit("resume_success", {
      roomId,
      myUsername: room.usernames[socket.id] || "",
      partnerUsername,
      chatMode: room.chatMode,
      revealAt: room.revealAt,
      myHasPhoto: Boolean(room.photos[socket.id]),
      partnerHasPhoto: Boolean(
        partnerSocketId ? room.photos[partnerSocketId] : null,
      ),
      messageHistory: buildMessageHistoryForSocket(room, socket.id),
    });
  });

  // ── Disconnect ──────────────────────────────────────────────────────────────
  socket.on("disconnect", () => {
    console.log(`[disconnect] ${socket.id}`);

    // Remove from waiting queue if present
    removeWaitingEntry(socket.id);

    // End chat only after a grace period to allow mobile background reconnects.
    scheduleDisconnectEnd(socket.id);
  });
});

function scheduleDisconnectEnd(socketId) {
  const roomId = socketToRoom.get(socketId);
  if (!roomId) return;

  const room = activeRooms.get(roomId);
  if (!room) return;

  if (room.disconnectTimers[socketId]) {
    clearTimeout(room.disconnectTimers[socketId]);
  }

  room.disconnectTimers[socketId] = setTimeout(() => {
    const latestRoomId = socketToRoom.get(socketId);
    if (latestRoomId === roomId) {
      handleEndChat(socketId);
    }
  }, DISCONNECT_GRACE_MS);
}

function handleEndChat(socketId) {
  const roomId = socketToRoom.get(socketId);
  if (!roomId) return;

  const room = activeRooms.get(roomId);
  if (!room) return;

  // Notify all users in the room that the chat ended
  io.to(roomId).emit("chat_ended");

  if (room.revealTimerId) {
    clearInterval(room.revealTimerId);
  }

  Object.values(room.disconnectTimers || {}).forEach((timerId) => {
    clearTimeout(timerId);
  });

  // Cleanup
  for (const uid of room.users) {
    socketToRoom.delete(uid);
    io.sockets.sockets.get(uid)?.leave(roomId);
  }

  activeRooms.delete(roomId);
  console.log(`[end] room ${roomId} closed`);
}

function startRevealTimer(roomId) {
  const room = activeRooms.get(roomId);
  if (!room || room.chatMode !== "photo_reveal" || !room.revealAt) return;

  const emitTimer = () => {
    const currentRoom = activeRooms.get(roomId);
    if (!currentRoom || currentRoom.photosRevealed) return;

    const remainingMs = Math.max(0, currentRoom.revealAt - Date.now());
    io.to(roomId).emit("reveal_timer", {
      revealAt: currentRoom.revealAt,
      remainingMs,
    });

    if (remainingMs <= 0) {
      const [firstUserId, secondUserId] = currentRoom.users;
      currentRoom.photosRevealed = true;
      const revealTimestamp = Date.now();

      currentRoom.messageHistory.push({
        type: "photo_reveal",
        timestamp: revealTimestamp,
      });
      trimHistory(currentRoom);

      io.to(firstUserId).emit("photos_revealed", {
        myPhoto: currentRoom.photos[firstUserId],
        partnerPhoto: currentRoom.photos[secondUserId],
        timestamp: revealTimestamp,
      });
      io.to(secondUserId).emit("photos_revealed", {
        myPhoto: currentRoom.photos[secondUserId],
        partnerPhoto: currentRoom.photos[firstUserId],
        timestamp: revealTimestamp,
      });

      if (currentRoom.revealTimerId) {
        clearInterval(currentRoom.revealTimerId);
        currentRoom.revealTimerId = null;
      }
    }
  };

  emitTimer();
  room.revealTimerId = setInterval(emitTimer, 1000);
}

const PORT = process.env.PORT || 4000;
server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
});
