import express from "express";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { Server } from "socket.io";
import sqlite3 from "sqlite3";
import { open } from "sqlite";

const db = await open({
  filename: "chat.db",
  driver: sqlite3.Database,
});

await db.exec(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_offset TEXT UNIQUE,
    content TEXT
  );
`);

const app = express();
const server = createServer(app);
const io = new Server(server, {
  connectionStateRecovery: {},
});

const __dirname = dirname(fileURLToPath(import.meta.url));

console.log("__dirname", __dirname);

app.get("/", (req, res) => {
  res.sendFile(join(__dirname, "index.html"));
});

io.on("connection", async (socket) => {
  console.log("a user connected");
  socket.on("disconnect", () => {
    console.log("user disconnected");
  });
  socket.on("chat message", async (msg, clientOffset, callback) => {
    let result;
    try {
      result = await db.run(
        "INSERT INTO messages (content,client_offset) VALUES (?,?)",
        msg,
        clientOffset,
      );
      console.log("插入成功, lastID:", result.lastID);
      // ✅ 先广播消息给所有客户端（包括发送者）
      io.emit("chat message", msg, result.lastID);

      // ✅ 然后确认消息处理成功（标准格式）
      callback({
        statusCode: 200,
        message: "message inserted",
        lastID: result.lastID,
      });
    } catch (e) {
      // SQLITE_CONSTRAINT 错误码通常是 19
      if (e.errno === 19 || e.code === "SQLITE_CONSTRAINT") {
        console.log("消息重复，clientOffset:", clientOffset);
        // ✅ 返回错误信息（第一个参数是错误对象或错误信息）
        callback({statusCode: 400, message: "message already inserted"});
        // 或者使用对象格式
        // callback('message already inserted', null);
      } else {
        console.error("数据库错误:", e);
        // ✅ 返回服务器错误
        callback({statusCode: 500, message: e});
      }
    }
    // acknowledge the event
  });

  if (!socket.recovered) {
    try {
      await db.each(
        "SELECT id, content, client_offset FROM messages WHERE id > ?",
        [socket.handshake.auth.serverOffset || 0],
        (_err, row) => {
          if (_err) {
            console.error('查询错误:', _err);
            return;
          }

          console.log('恢复消息:', row);
          // 发送恢复的消息给当前客户端
          socket.emit('chat message', row.content, row.id);
        },
      );
      console.log('消息恢复完成');
    } catch (e) {
      console.error('恢复消息失败:', e);
    }
  }

  socket.onAny((eventName, ...args) => {
  console.log("receive eventName", eventName);
  console.log("receive args", args);
  });
  socket.onAnyOutgoing((eventName, ...args) => {
    console.log("outgoing eventName", eventName); // 'hello'
    console.log("outgoing args", args); // [ 1, '2', { 3: '4', 5: ArrayBuffer (1) [ 6 ] } ]
  });
  // // join the room named 'some room'
  // socket.join("some room");

  // // broadcast to all connected clients in the room
  // io.to("some room").emit("hello", "world");

  // // broadcast to all connected clients except those in the room
  // io.except("some room").emit("hello", "world");

  // // leave the room
  // socket.leave("some room");
});

server.listen(3777, () => {
  console.log("Server is running on port 3777");
});
