# 📝 SyncText Collaborative Editor

This project implements a real-time, CRDT-based collaborative text editor using lock-free IPC (Shared Memory and Message Queues), as specified in the CS69201 project guidelines.

## ⚙️ Compilation

The project uses the C++11 standard library (`<thread>`, `<atomic>`) and POSIX libraries for IPC.

To compile the final program (`sync.cpp`):

```bash
g++ sync.cpp -o editor -std=c++11 -lpthread -lrt
```

- **-std=c++11**: Required for thread and atomic support.  
- **-lpthread**: Required for `std::thread`.  
- **-lrt**: Required for POSIX Shared Memory (`shm_open`) and Message Queues (`mq_open`).

---

## 🚀 Execution

Open a new terminal for each user (up to 5).

In each terminal, run the editor with a unique user ID:

**Terminal 1:**
```bash
./editor user_1
```

**Terminal 2:**
```bash
./editor user_2
```

**Terminal 3:**
```bash
./editor user_3
```

---

## 🧠 How It Works

- Each user edits a local document file (e.g., `user_1_doc.txt`, `user_2_doc.txt`).  
- When a user saves the file, the program detects the change and broadcasts it via shared memory/message queues.  
- After the merge condition (5 pending operations), all user files synchronize automatically.  
- Conflicts are resolved using a **Last-Writer-Wins (LWW)** strategy to ensure all files converge to the same state.

---

## 🧪 Testing

1. Run 2–3 instances of the `./editor` program in separate terminals.  
2. Edit any user’s local `.txt` file using an editor like `gedit`, `nano`, or `vim`.  
3. Observe the broadcast and automatic updates in all other terminals.  
4. Test conflicting edits — the system will resolve them via **LWW** and maintain consistency.

---

## 📦 Dependencies

- **pthread** — POSIX threads library (`-lpthread`)  
- **rt** — POSIX real-time extensions (`-lrt`)

---

## 💻 Platform

- **OS:** Ubuntu 22.04  
- **Compiler:** g++ (Ubuntu 11.4.0) 11.4.0  
- **Standard:** C++11

---

## 🧾 Summary

| Feature | Description |
|----------|--------------|
| Synchronization | Lock-free (Shared Memory + Message Queues) |
| Consistency Model | CRDT (Last-Writer-Wins) |
| Supported Users | Up to 5 |
| Document Type | Plain text (`.txt`) |
| Conflict Handling | LWW automatic merge |
