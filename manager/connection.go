package manager

import (
	"container/list"
	"sync"
	"sync/atomic"
	"time"
)

type Client struct {
	ID          string
	IP          string
	UserAgent   string
	ConnectedAt time.Time
	LastSeen    time.Time
	Messages    chan []byte
	Done        chan struct{}
	mu          sync.RWMutex
}

func (c *Client) UpdateLastSeen() {
	c.mu.Lock()
	c.LastSeen = time.Now()
	c.mu.Unlock()
}

type ConnectionManager struct {
	clients      sync.Map // map[string]*Client
	clientsCount int64
	register     chan *Client
	unregister   chan *Client
	broadcast    chan []byte
	shutdown     chan struct{}
	clientList   *list.List
	listMu       sync.RWMutex
}

func NewConnectionManager() *ConnectionManager {
	cm := &ConnectionManager{
		register:   make(chan *Client, 10000),
		unregister: make(chan *Client, 10000),
		broadcast:  make(chan []byte, 100000),
		shutdown:   make(chan struct{}),
		clientList: list.New(),
	}

	go cm.run()
	return cm
}

func (cm *ConnectionManager) run() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case client := <-cm.register:
			cm.clients.Store(client.ID, client)
			atomic.AddInt64(&cm.clientsCount, 1)
			cm.listMu.Lock()
			cm.clientList.PushBack(client.ID)
			cm.listMu.Unlock()

		case client := <-cm.unregister:
			if _, loaded := cm.clients.LoadAndDelete(client.ID); loaded {
				atomic.AddInt64(&cm.clientsCount, -1)
				close(client.Messages)
				close(client.Done)

				// Remove from list
				cm.listMu.Lock()
				for e := cm.clientList.Front(); e != nil; e = e.Next() {
					if e.Value.(string) == client.ID {
						cm.clientList.Remove(e)
						break
					}
				}
				cm.listMu.Unlock()
			}

		case message := <-cm.broadcast:
			cm.listMu.RLock()
			for e := cm.clientList.Front(); e != nil; e = e.Next() {
				clientID := e.Value.(string)
				if clientInterface, ok := cm.clients.Load(clientID); ok {
					client := clientInterface.(*Client)
					select {
					case client.Messages <- message:
						// Message sent successfully
					default:
						// Buffer full, skip this client
					}
				}
			}
			cm.listMu.RUnlock()

		case <-ticker.C:
			cm.cleanupStaleConnections()

		case <-cm.shutdown:
			return
		}
	}
}

func (cm *ConnectionManager) cleanupStaleConnections() {
	var clientsToRemove []string

	cm.clients.Range(func(key, value interface{}) bool {
		client := value.(*Client)
		client.mu.RLock()
		stale := time.Since(client.LastSeen) > 5*time.Minute
		client.mu.RUnlock()

		if stale {
			clientsToRemove = append(clientsToRemove, client.ID)
		}
		return true
	})

	for _, id := range clientsToRemove {
		if clientInterface, ok := cm.clients.Load(id); ok {
			client := clientInterface.(*Client)
			cm.unregister <- client
		}
	}
}

func (cm *ConnectionManager) RegisterClient(client *Client) {
	cm.register <- client
}

func (cm *ConnectionManager) UnregisterClient(client *Client) {
	cm.unregister <- client
}

func (cm *ConnectionManager) Broadcast(message []byte) {
	select {
	case cm.broadcast <- message:
	default:
		// Broadcast channel is full, drop message
	}
}

func (cm *ConnectionManager) GetClientCount() int64 {
	return atomic.LoadInt64(&cm.clientsCount)
}

func (cm *ConnectionManager) Shutdown() {
	close(cm.shutdown)
}

// Pool for reusing client structs
var clientPool = sync.Pool{
	New: func() interface{} {
		return &Client{
			Messages: make(chan []byte, 256),
			Done:     make(chan struct{}),
		}
	},
}

func NewClientFromPool(id, ip, userAgent string) *Client {
	client := clientPool.Get().(*Client)
	client.ID = id
	client.IP = ip
	client.UserAgent = userAgent
	client.ConnectedAt = time.Now()
	client.LastSeen = time.Now()
	return client
}

func ReturnClientToPool(client *Client) {
	client.ID = ""
	client.IP = ""
	client.UserAgent = ""
	clientPool.Put(client)
}
