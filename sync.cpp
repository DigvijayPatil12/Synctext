#include <iostream>
#include <string>
#include <vector>
#include <fstream>
#include <thread>
#include <atomic>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <algorithm> // For std::max, std::min
#include <set>       // For conflict resolution
#include <cerrno>    // Required for 'errno'

// POSIX/Linux Headers
#include <unistd.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <mqueue.h>
#include <csignal>
#include <cstring>

// --- Project Constants ---

const char* SHM_NAME = "/synctext_registry";
const int MAX_USERS = 5;
const int POLL_INTERVAL_MS = 100;
const int N_OPS_PER_BROADCAST = 5; // N=5 batching
const int MAX_LOG_MESSAGES = 10;
const int MAX_BUFFER_OPS = 100; // Size of our lock-free buffer
const int MAX_USER_ID_LEN = 64;
const int MAX_MQ_NAME_LEN = 64;
const int MAX_CONTENT_LEN = 256;

// --- Core Data Structures ---

enum OperationType {
    REPLACE,
    INSERT,
    DELETE
};

struct UpdateObject {
    OperationType opType;
    int lineNumber;
    int startCol;
    int endCol; // Needed for conflict detection
    char oldContent[MAX_CONTENT_LEN];
    char newContent[MAX_CONTENT_LEN];
    time_t timestamp;
    char userId[MAX_USER_ID_LEN];
};

struct UserInfo {
    char userId[MAX_USER_ID_LEN];
    char mqName[MAX_MQ_NAME_LEN];
    std::atomic<bool> inUse;
};

struct SharedRegistry {
    std::atomic<bool> initialized;
    UserInfo users[MAX_USERS];
};

// --- Global Variables ---

SharedRegistry* registry = nullptr;
int mySlot = -1;
std::string myUserId;
std::string myMqName;
std::string localFilename;
std::vector<std::string> previousContent;
mqd_t myMq = (mqd_t)-1;
int shm_fd = -1;

// Buffer for local changes
std::vector<UpdateObject> localOpBuffer;

// Main-thread-only buffer for *pending* received ops (to be merged)
std::vector<UpdateObject> g_receivedOpBuffer;

// Lock-free SPSC (Single-Producer, Single-Consumer) Ring Buffer
// The listener thread (Producer) writes, the main thread (Consumer) reads.
UpdateObject      g_receivedBuffer[MAX_BUFFER_OPS];
std::atomic<size_t> g_receivedBufferWriteIndex{0};
std::atomic<size_t> g_receivedBufferReadIndex{0};

// Main-thread-only buffers for display
std::vector<std::string> g_displayLog;
std::string g_lastChangeMsg = "No changes detected yet.";

// --- Utility Functions ---

// Gets the last modification time of a file
long getFileModTime(const std::string& filename) {
    struct stat fileStat;
    if (stat(filename.c_str(), &fileStat) == -1) {
        return -1;
    }
    return fileStat.st_mtime;
}

// Loads file content into a vector of strings
std::vector<std::string> loadContent(const std::string& filename) {
    std::vector<std::string> content;
    std::ifstream file(filename);
    std::string line;
    while (std::getline(file, line)) {
        content.push_back(line);
    }
    file.close();
    return content;
}

// Writes the in-memory content back to the local file
void writeContentToFile(const std::string& filename, const std::vector<std::string>& content) {
    std::ofstream file(filename);
    if (!file.is_open()) {
        perror("writeContentToFile");
        return;
    }

    for (size_t i = 0; i < content.size(); ++i) {
        file << content[i];
        if (i < content.size() - 1) {
             file << std::endl;
        } else if (content.size() > 0 && !content[i].empty()) {
             file << std::endl;
        }
    }
    file.close();
}

// Gets a list of active users from shared memory
std::vector<std::string> getActiveUsers() {
    std::vector<std::string> activeUsers;
    if (!registry) return activeUsers;

    for (int i = 0; i < MAX_USERS; ++i) {
        if (registry->users[i].inUse.load()) {
            activeUsers.push_back(registry->users[i].userId);
        }
    }
    return activeUsers;
}

// Clears the screen and redraws the entire UI state
void displayDocument(const std::vector<std::string>& content, const std::string& lastChangeMsg) {
    system("clear");

    std::cout << "--- SyncText Editor ---" << std::endl;
    std::cout << "Document: " << localFilename << " (User: " << myUserId << ")" << std::endl;

    std::vector<std::string> users = getActiveUsers();
    std::cout << "Active Users (" << users.size() << "): ";
    for (const auto& user : users) {
        std::cout << user << " ";
    }
    std::cout << std::endl;
    std::cout << "---------------------------------------" << std::endl;

    for (int i = 0; i < content.size(); ++i) {
        std::cout << std::setw(3) << i << ": " << content[i] << std::endl;
    }

    std::cout << "---------------------------------------" << std::endl;
    if (!lastChangeMsg.empty()) {
        std::cout << "Status: " << lastChangeMsg << std::endl;
    }

    std::cout << "--- Message Log (Last " << MAX_LOG_MESSAGES << ") ---" << std::endl;
    if (g_displayLog.empty()) {
        std::cout << "(No new messages)" << std::endl;
    } else {
        for (const auto& msg : g_displayLog) {
            std::cout << msg << std::endl;
        }
    }
    std::cout << "---------------------------------------" << std::endl;
    std::cout << "Monitoring for changes... (Press Ctrl+C to exit)" << std::endl;
}

// --- Cleanup ---

// Signal handler to unregister and clean up IPC resources on exit
void handleSignal(int sig) {
    std::cout << "\nCaught signal " << sig << ". Cleaning up and exiting." << std::endl;

    if (registry && mySlot != -1) {
        registry->users[mySlot].inUse.store(false);
    }

    if (registry) {
        munmap(registry, sizeof(SharedRegistry));
    }

    if (shm_fd != -1) {
        close(shm_fd);
    }

    if (myMq != (mqd_t)-1) {
        mq_close(myMq);
    }
    mq_unlink(myMqName.c_str());

    // Check if we are the last user
    bool lastUser = true;
    if (registry) {
        for (int i = 0; i < MAX_USERS; ++i) {
            if (registry->users[i].inUse.load()) {
                lastUser = false;
                break;
            }
        }
    }

    if (lastUser) {
        std::cout << "Last user exited. Unlinking shared memory." << std::endl;
        shm_unlink(SHM_NAME);
    }

    exit(0);
}

// --- Part 1: Change Detection ---

// A simple diff algorithm to find the first and last differing characters
void findSimpleDiff(const std::string& oldLine, const std::string& newLine, UpdateObject& op) {
    int oldLen = oldLine.length();
    int newLen = newLine.length();

    int start = 0;
    while (start < oldLen && start < newLen && oldLine[start] == newLine[start]) {
        start++;
    }
    op.startCol = start;

    int oldEnd = oldLen - 1;
    int newEnd = newLen - 1;
    while (oldEnd >= start && newEnd >= start && oldLine[oldEnd] == newLine[newEnd]) {
        oldEnd--;
        newEnd--;
    }

    op.endCol = oldEnd; // The end of the *original* affected range

    std::string oldSub = (start > oldEnd) ? "" : oldLine.substr(start, oldEnd - start + 1);
    std::string newSub = (start > newEnd) ? "" : newLine.substr(start, newEnd - start + 1);

    strncpy(op.oldContent, oldSub.c_str(), MAX_CONTENT_LEN - 1);
    strncpy(op.newContent, newSub.c_str(), MAX_CONTENT_LEN - 1);
    op.oldContent[MAX_CONTENT_LEN - 1] = '\0';
    op.newContent[MAX_CONTENT_LEN - 1] = '\0';

    if (oldSub.empty()) {
        op.opType = INSERT;
    } else {
        op.opType = REPLACE; // ALWAYS REPLACE, even if newSub is empty
    }
}

// Compares the in-memory content with the new file content
std::vector<UpdateObject> detectChanges(const std::vector<std::string>& oldContent) {
    std::vector<UpdateObject> changes;
    std::vector<std::string> newContent = loadContent(localFilename);

    int oldLines = oldContent.size();
    int newLines = newContent.size();
    int minLines = std::min(oldLines, newLines);

    // 1. Check for modified lines
    for (int i = 0; i < minLines; ++i) {
        if (oldContent[i] != newContent[i]) {
            UpdateObject op;
            op.lineNumber = i;
            findSimpleDiff(oldContent[i], newContent[i], op);
            changes.push_back(op);
        }
    }

    // 2. Check for added lines
    for (int i = minLines; i < newLines; ++i) {
        UpdateObject op;
        op.lineNumber = i;
        op.startCol = 0;
        op.endCol = -1; // Represents empty range
        op.opType = INSERT;
        strncpy(op.oldContent, "", MAX_CONTENT_LEN - 1);
        op.oldContent[MAX_CONTENT_LEN - 1] = '\0'; // Added for safety
        strncpy(op.newContent, newContent[i].c_str(), MAX_CONTENT_LEN - 1);
        op.newContent[MAX_CONTENT_LEN - 1] = '\0';
        changes.push_back(op);
    }

    // 3. Check for deleted lines
    for (int i = minLines; i < oldLines; ++i) {
        UpdateObject op;
        op.lineNumber = i;
        op.startCol = 0;
        op.endCol = oldContent[i].length() - 1; // Range is the whole line
        op.opType = DELETE;
        strncpy(op.oldContent, oldContent[i].c_str(), MAX_CONTENT_LEN - 1);
        op.oldContent[MAX_CONTENT_LEN - 1] = '\0';
        strncpy(op.newContent, "", MAX_CONTENT_LEN - 1);
        op.newContent[MAX_CONTENT_LEN - 1] = '\0'; // Added for safety
        changes.push_back(op);
    }

    return changes;
}

// --- Part 2: Broadcasting & Listening ---

// (PRODUCER) Listener thread function
void listenerThread() {
    char buffer[sizeof(UpdateObject) + 1];
    UpdateObject receivedObj;

    while (true) {
        ssize_t bytesRead = mq_receive(myMq, buffer, sizeof(UpdateObject), NULL);

        if (bytesRead == sizeof(UpdateObject)) {
            memcpy(&receivedObj, buffer, sizeof(UpdateObject));

            // --- SPSC Lock-Free Write ---
            size_t writeIndex = g_receivedBufferWriteIndex.load(std::memory_order_relaxed);
            size_t nextWriteIndex = (writeIndex + 1) % MAX_BUFFER_OPS;

            if (nextWriteIndex == g_receivedBufferReadIndex.load(std::memory_order_acquire)) {
                // Buffer is full, drop the message
                continue;
            }

            g_receivedBuffer[writeIndex] = receivedObj;
            g_receivedBufferWriteIndex.store(nextWriteIndex, std::memory_order_release);
            // --- End SPSC Write ---

        } else if (bytesRead == -1) {
            // Non-blocking read failed (or error), sleep briefly
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }
}

// Sends a buffer of operations to all other active users
void broadcastOperations(const std::vector<UpdateObject>& opsToBroadcast) {
    if (!registry) return;

    g_lastChangeMsg = "Broadcasting " + std::to_string(opsToBroadcast.size()) + " operations...\n";

    for (int i = 0; i < MAX_USERS; ++i) {
        if (i == mySlot) {
            continue; // Don't send to self
        }

        if (registry->users[i].inUse.load()) {
            char targetMqName[MAX_MQ_NAME_LEN];
            strncpy(targetMqName, registry->users[i].mqName, MAX_MQ_NAME_LEN);

            mqd_t targetMq = mq_open(targetMqName, O_WRONLY);
            if (targetMq == (mqd_t)-1) {
                // perror("mq_open (target)");
                continue;
            }

            for (const auto& op : opsToBroadcast) {
                // Blocking retry loop
                while (true) {
                    if (mq_send(targetMq, (const char*)&op, sizeof(UpdateObject), 0) == 0) {
                        // Success! Sent this op.
                        break;
                    }

                    // Send failed
                    if (errno == EAGAIN) {
                        // We wait for 10ms and retry sending the *same* message.
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                        continue; // Retry the loop
                    }

                    // It was a *real* error (e.g., EBADF, EMSGSIZE)
                    perror("mq_send failed with a real error");
                    break; // Stop trying to send this message
                }
            }
            mq_close(targetMq);
        }
    }
}

// --- Part 3: Merging & Synchronization ---

// (CONSUMER) Main thread function to process updates from the lock-free buffer
void processReceivedMessages() {
    size_t readIndex = g_receivedBufferReadIndex.load(std::memory_order_relaxed);
    size_t writeIndex = g_receivedBufferWriteIndex.load(std::memory_order_acquire);

    while (readIndex != writeIndex) {
        // --- SPSC Lock-Free Read ---
        const UpdateObject& op = g_receivedBuffer[readIndex];

        // 1. Add to main-thread merge buffer
        g_receivedOpBuffer.push_back(op);

        // 2. Add to display log
        std::string msg = "[Received from " + std::string(op.userId) + "]: ";
        msg += "Line " + std::to_string(op.lineNumber) + ", ";

        if (op.opType == INSERT) msg += "INSERT '" + std::string(op.newContent) + "'";
        else if (op.opType == DELETE) msg += "DELETE '" + std::string(op.oldContent) + "'";
        else msg += "REPLACE '" + std::string(op.oldContent) + "' -> '" + std::string(op.newContent) + "'";

        g_displayLog.push_back(msg);

        if (g_displayLog.size() > MAX_LOG_MESSAGES) {
            g_displayLog.erase(g_displayLog.begin());
        }

        readIndex = (readIndex + 1) % MAX_BUFFER_OPS;
        // --- End SPSC Read ---
    }

    g_receivedBufferReadIndex.store(readIndex, std::memory_order_release);
}

// Applies a single operation to the in-memory document
void applyOperation(std::vector<std::string>& content, const UpdateObject& op) {
    if (op.opType == INSERT) {
        if (op.lineNumber > content.size()) {
            content.resize(op.lineNumber, "");
        }
        if (op.lineNumber == content.size()) {
            content.push_back(op.newContent);
        } else {
            std::string& line = content[op.lineNumber];
            if (op.startCol > line.length()) {
                line.append(op.newContent);
            } else {
                line.insert(op.startCol, op.newContent);
            }
        }
    }
    else if (op.opType == DELETE) {
        if (op.lineNumber >= content.size()) {
            return;
        }

        std::string& line = content[op.lineNumber];
        if (op.startCol == 0 && op.endCol >= line.length() - 1) {
            content.erase(content.begin() + op.lineNumber);
        } else {
            if (op.startCol < line.length()) {
                int len = std::min((int)line.length() - op.startCol, op.endCol - op.startCol + 1);
                if (len > 0) {
                    line.erase(op.startCol, len);
                }
            }
        }
    }
    else if (op.opType == REPLACE) {
        if (op.lineNumber >= content.size()) {
            return;
        }

        std::string& line = content[op.lineNumber];
        if (op.startCol < line.length()) {
            int len = std::min((int)line.length() - op.startCol, op.endCol - op.startCol + 1);
            if (len < 0) len = 0;
            line.replace(op.startCol, len, op.newContent);
        } else if (op.startCol == line.length()) {
            line.append(op.newContent);
        }
    }
}

// Checks if two operations conflict
bool doOperationsConflict(const UpdateObject& op1, const UpdateObject& op2) {
    if (op1.lineNumber != op2.lineNumber) {
        return false;
    }
    int start1 = op1.startCol;
    int end1 = (op1.endCol < op1.startCol) ? op1.startCol : op1.endCol;
    int start2 = op2.startCol;
    int end2 = (op2.endCol < op2.startCol) ? op2.startCol : op2.endCol;
    return std::max(start1, start2) <= std::min(end1, end2);
}

// Resolves a conflict between two operations using LWW
const UpdateObject& resolveConflict(const UpdateObject& op1, const UpdateObject& op2) {
    if (op1.timestamp > op2.timestamp) {
        return op1;
    }
    if (op2.timestamp > op1.timestamp) {
        return op2;
    }
    if (strcmp(op1.userId, op2.userId) < 0) {
        return op1;
    } else {
        return op2;
    }
}

// Processes a list of ops, resolves all conflicts, and returns a final list of ops to apply
std::vector<UpdateObject> resolveAllConflicts(const std::vector<UpdateObject>& allOps) {
    std::vector<UpdateObject> finalOps;
    std::set<int> discardedIndices;

    for (int i = 0; i < allOps.size(); ++i) {
        if (discardedIndices.count(i)) {
            continue;
        }

        const UpdateObject* winningOp = &allOps[i];

        for (int j = i + 1; j < allOps.size(); ++j) {
            if (discardedIndices.count(j)) {
                continue;
            }

            if (doOperationsConflict(*winningOp, allOps[j])) {
                const UpdateObject& winner = resolveConflict(*winningOp, allOps[j]);

                if (&winner == winningOp) {
                    discardedIndices.insert(j);
                } else {
                    discardedIndices.insert(i);
                    winningOp = &allOps[j];
                    break;
                }
            }
        }

        if (discardedIndices.count(i) == 0) {
            finalOps.push_back(*winningOp);
        }
    }
    return finalOps;
}

// --- Setup Functions ---

void setupSharedMemory() {
    shm_fd = shm_open(SHM_NAME, O_CREAT | O_RDWR, 0666);
    if (shm_fd == -1) {
        perror("shm_open");
        exit(1);
    }
    ftruncate(shm_fd, sizeof(SharedRegistry));
    registry = (SharedRegistry*)mmap(0, sizeof(SharedRegistry),
                                     PROT_READ | PROT_WRITE,
                                     MAP_SHARED, shm_fd, 0);
    if (registry == MAP_FAILED) {
        perror("mmap");
        exit(1);
    }
    bool expected_init = false;
    if (registry->initialized.compare_exchange_strong(expected_init, true)) {
        std::cout << "First user. Initializing shared registry..." << std::endl;
        for (int i = 0; i < MAX_USERS; ++i) {
            registry->users[i].inUse.store(false);
            memset(registry->users[i].userId, 0, MAX_USER_ID_LEN);
            memset(registry->users[i].mqName, 0, MAX_MQ_NAME_LEN);
        }
    }
}

void registerUser() {
    for (int i = 0; i < MAX_USERS; ++i) {
        bool expected_inUse = false;
        if (registry->users[i].inUse.compare_exchange_strong(expected_inUse, true)) {
            mySlot = i;
            strncpy(registry->users[i].userId, myUserId.c_str(), MAX_USER_ID_LEN - 1);
            registry->users[i].userId[MAX_USER_ID_LEN - 1] = '\0'; // Guarantee null-termination
            strncpy(registry->users[i].mqName, myMqName.c_str(), MAX_MQ_NAME_LEN - 1);
            registry->users[i].mqName[MAX_MQ_NAME_LEN - 1] = '\0'; // Guarantee null-termination

            std::cout << "Registered as " << myUserId << " in slot " << mySlot << std::endl;
            return;
        }
    }
    std::cerr << "Error: Max users (" << MAX_USERS << ") reached. Exiting." << std::endl;
    munmap(registry, sizeof(SharedRegistry));
    close(shm_fd);
    shm_unlink(SHM_NAME);
    exit(1);
}

void setupMessageQueue() {
    struct mq_attr attr;
    memset(&attr, 0, sizeof(attr));
    attr.mq_maxmsg = 10;
    attr.mq_msgsize = sizeof(UpdateObject);
    attr.mq_flags = O_NONBLOCK;
    mq_unlink(myMqName.c_str());
    myMq = mq_open(myMqName.c_str(), O_CREAT | O_RDONLY | O_NONBLOCK, 0666, &attr);
    if (myMq == (mqd_t)-1) {
        perror("mq_open (self)");
        exit(1);
    }
    std::cout << "Message queue created: " << myMqName << std::endl;
}

void initializeLocalFile() {
    std::ifstream f(localFilename);
    if (f.good()) {
        f.close();
        return;
    }
    f.close();

    std::cout << "Creating initial document: " << localFilename << std::endl;
    std::ofstream doc(localFilename);
    doc << "Line 0: Hello World" << std::endl;
    doc << "Line 1: This is a collaborative editor" << std::endl;
    doc << "Line 2: Welcome to SyncText" << std::endl;
    doc << "Line 3: Edit this document and see real-time updates" << std::endl;
    doc.close();
}

// --- Main ---

int main(int argc, char* argv[]) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <user_id>" << std::endl;
        return 1;
    }

    // 1. Set global variables
    myUserId = argv[1];
    localFilename = myUserId + "_doc.txt";
    myMqName = "/queue_" + myUserId;

    // 2. Setup IPC and signal handling
    signal(SIGINT, handleSignal);
    setupSharedMemory();
    registerUser();
    setupMessageQueue();

    // 3. Setup local document
    initializeLocalFile();
    previousContent = loadContent(localFilename); // 'previousContent' is now the "last synced state"
    long lastModTime = getFileModTime(localFilename);

    // 4. Start Listener Thread
    std::thread listener(listenerThread);
    listener.detach();

    // 5. Main Thread Loop
    while (true) {
        // Consume Received Messages
        processReceivedMessages();

        // Redraw Screen
        displayDocument(previousContent, g_lastChangeMsg); // Display the *synced* content
        std::this_thread::sleep_for(std::chrono::milliseconds(POLL_INTERVAL_MS));

        // Check for Local Changes
        long newModTime = getFileModTime(localFilename);

        if (newModTime > lastModTime) {
            lastModTime = newModTime;

            // Detect changes against the *last synced state*
            std::vector<UpdateObject> newChanges = detectChanges(previousContent);

            if (!newChanges.empty()) {
                g_lastChangeMsg = "Local change detected: \n";
                for (auto& op : newChanges) {
                    op.timestamp = std::time(nullptr);
                    strncpy(op.userId, myUserId.c_str(), MAX_USER_ID_LEN - 1);
                    op.userId[MAX_USER_ID_LEN - 1] = '\0'; // Guarantee null-termination

                    localOpBuffer.push_back(op); // Add to local buffer for merging

                    g_lastChangeMsg += "  > Line " + std::to_string(op.lineNumber) +
                                     ", '" + op.oldContent + "' -> '" + op.newContent + "'\n";
                }

                // Broadcast immediately to fix stalemate
                broadcastOperations(newChanges);

            } else {
                 g_lastChangeMsg = "File saved, but no content change detected.";
            }
        } else {
            // Reset status message if no changes
            if (g_lastChangeMsg.find("Local change detected:") != std::string::npos ||
                g_lastChangeMsg.find("File saved,") != std::string::npos ||
                g_lastChangeMsg.find("Broadcasting") != std::string::npos ||
                g_lastChangeMsg.find("Merging") != std::string::npos) {
                 g_lastChangeMsg = "Monitoring for file changes...";
            }
        }

        // Merge Received Changes (N=5 Batching)
        // Merge if N total ops (local or received) are pending
        if (localOpBuffer.size() + g_receivedOpBuffer.size() >= N_OPS_PER_BROADCAST) {

            // 1. Collect all ops to merge
            std::vector<UpdateObject> opsToMerge = localOpBuffer;
            opsToMerge.insert(opsToMerge.end(), g_receivedOpBuffer.begin(), g_receivedOpBuffer.end());

            localOpBuffer.clear(); // Clear the buffers *before* merging
            g_receivedOpBuffer.clear();

            // 2. Resolve conflicts
            std::vector<UpdateObject> finalOps = resolveAllConflicts(opsToMerge);

            g_lastChangeMsg = "Merging " + std::to_string(finalOps.size()) +
                              " total updates (out of " + std::to_string(opsToMerge.size()) + ").\n";

            // Sort for stable index applying
            std::sort(finalOps.begin(), finalOps.end(), [](const UpdateObject& a, const UpdateObject& b) {
                if (a.opType == DELETE && b.opType != DELETE) {
                    return false;
                }
                if (a.opType != DELETE && b.opType == DELETE) {
                    return true;
                }
                if (a.opType == DELETE && b.opType == DELETE) {
                    return a.lineNumber > b.lineNumber;
                }
                return a.lineNumber < b.lineNumber;
            });

            // 3. Apply winning & non-conflicting ops
            for (const auto& op : finalOps) {
                applyOperation(previousContent, op);
                g_lastChangeMsg += "  > Applying: L" + std::to_string(op.lineNumber) +
                                   " (" + op.userId + ")\n";
            }

            // 4. Update local document & display
            writeContentToFile(localFilename, previousContent); // 'previousContent' is now the new synced state
            lastModTime = getFileModTime(localFilename); // Prevent re-detecting our own merge
        }
    }

    return 0; // Unreachable
}