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

io.on("connection", async(socket) => {
  console.log("a user connected");
  socket.on("disconnect", () => {
    console.log("user disconnected");
  });
  socket.on("chat message", async (msg) => {
    let result;
    try {
      result = await db.run("INSERT INTO messages (content) VALUES (?)", msg);
      console.log('result',result)
    } catch (e) {
      return;
    }
    io.emit("chat message", msg, result.lastID);
  });

  if(!socket.recovered){
    try{
      const count =await db.each('SELECT id, content FROM messages WHERE id > ?',[socket.handshake.auth.serverOffset || 0],(_err,row)=>{
        console.log('row',row)
        socket.emit('chat message',row.content,row.id)
      })
        console.log('count',count)
    }catch(e){
      
    }
  }
  // socket.onAny((eventName, ...args) => {
    // console.log("receive eventName", eventName);
    // console.log("receive args", args);
  // });
  // socket.onAnyOutgoing((eventName, ...args) => {
    // console.log('outgoing eventName',eventName); // 'hello'
    // console.log('outgoing args',args); // [ 1, '2', { 3: '4', 5: ArrayBuffer (1) [ 6 ] } ]
  // });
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
