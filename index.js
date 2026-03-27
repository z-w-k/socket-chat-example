import express from "express";
import { createServer } from "node:http";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";
import { Server } from "socket.io";
import sqlite3 from "sqlite3";
import { open } from "sqlite";
import { availableParallelism } from "node:os";
import cluster from "node:cluster";
import { createAdapter, setupPrimary } from "@socket.io/cluster-adapter";

// cluster + adapter 的核心思路：
// 1) 一个主进程负责派生多个 worker（利用多核）
// 2) 每个 worker 都有自己的 Socket.IO 服务
// 3) 通过 cluster adapter 在 worker 间转发广播事件，保证“跨进程”也能收到消息
if (cluster.isPrimary) {
  const numCPUs = availableParallelism();
  // create one worker per available core
  for (let i = 0; i < numCPUs; i++) {
    cluster.fork({
      PORT: 3700 + i,
    });
  }
  // set up the adapter on the primary thread
  setupPrimary();
} else {
  const app = express();
  const server = createServer(app);
  const io = new Server(server, {
    // 允许客户端在短暂断线后进行状态恢复（减少消息丢失感知）
    connectionStateRecovery: {},
    // set up the adapter on each worker thread
    adapter: createAdapter(),
  });

  // SQLite 用作消息持久化层，避免服务重启后消息丢失
  const db = await open({
    filename: "chat.db",
    driver: sqlite3.Database,
  });

  // client_offset 唯一约束实现“幂等写入”：
  // 同一条客户端消息重复提交时，只会落库一次（防重）
  await db.exec(`
    CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      client_offset TEXT UNIQUE,
      content TEXT
    );
  `);

  const __dirname = dirname(fileURLToPath(import.meta.url));

  app.get("/", (req, res) => {
    res.sendFile(join(__dirname, "index.html"));
  });

  // 这是实时 API 的入口：每个 socket 连接代表一个在线会话
  io.on("connection", async (socket) => {
    console.log("a user connected");
    socket.on("disconnect", () => {
      console.log("user disconnected");
    });
    socket.on("chat message", async (msg, clientOffset, callback) => {
      let result;
      try {
        // 先写数据库再广播：
        // - 成功写入才广播，确保广播的数据有持久化记录
        // - clientOffset 作为去重键，支持客户端重试发送
        result = await db.run(
          "INSERT INTO messages (content,client_offset) VALUES (?,?)",
          msg,
          clientOffset,
        );
        console.log("插入成功, lastID:", result.lastID);
        // ✅ 先广播消息给所有客户端（包括发送者）
        io.emit("chat message", msg, result.lastID);

        // ACK 回调是“请求-响应”语义：
        // 服务端通过 callback 返回处理结果，客户端可据此更新本地状态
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
          callback({ statusCode: 400, message: "message already inserted" });
          // 或者使用对象格式
          // callback('message already inserted', null);
        } else {
          console.error("数据库错误:", e);
          // ✅ 返回服务器错误
          callback({ statusCode: 500, message: e });
        }
      }
      // acknowledge the event
    });

    // socket.recovered = true 表示 Socket.IO 已自动恢复到可用状态，
    // 这里仅在未恢复时，按 serverOffset 做“增量补发”
    if (!socket.recovered) {
      try {
        await db.each(
          // serverOffset 相当于“客户端已确认的最后一条消息 ID”
          // 查询比它新的消息，实现断线重连后的消息追赶
          "SELECT id, content, client_offset FROM messages WHERE id > ?",
          [socket.handshake.auth.serverOffset || 0],
          (_err, row) => {
            if (_err) {
              console.error("查询错误:", _err);
              return;
            }

            console.log("恢复消息:", row);
            // 发送恢复的消息给当前客户端
            socket.emit("chat message", row.content, row.id);
          },
        );
        console.log("消息恢复完成");
      } catch (e) {
        console.error("恢复消息失败:", e);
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

  // each worker will listen on a distinct port
  const port = process.env.PORT;

  server.listen(port, () => {
    console.log(`server running at http://localhost:${port}`);
  });
}
