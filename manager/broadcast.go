package manager

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// BroadcastMessage định nghĩa cấu trúc tin nhắn broadcast
type BroadcastMessage struct {
	Event     string           `json:"event"`
	Data      json.RawMessage  `json:"data"`
	Message   string           `json:"message"`
	Target    *BroadcastTarget `json:"target,omitempty"`
	ID        string           `json:"id"`
	Timestamp time.Time        `json:"timestamp"`
}

// BroadcastTarget định nghĩa đối tượng nhận tin nhắn
type BroadcastTarget struct {
	ClientIDs []string `json:"client_ids,omitempty"`
	Groups    []string `json:"groups,omitempty"`
	Exclude   []string `json:"exclude,omitempty"`
	All       bool     `json:"all"`
}

// GroupManager quản lý nhóm clients
type GroupManager struct {
	groups sync.Map // map[string]*ClientGroup
}

// ClientGroup nhóm các client
type ClientGroup struct {
	Name    string
	Clients sync.Map // map[string]*Client
	mu      sync.RWMutex
	Created time.Time
}

// BroadcastManager quản lý việc gửi broadcast message
type BroadcastManager struct {
	connectionManager *ConnectionManager
	groupManager      *GroupManager
	stats             *BroadcastStats
	messageQueue      chan *BroadcastMessage
	shutdown          chan struct{}
	workerCount       int
	workersWg         sync.WaitGroup
}

// BroadcastStats thống kê broadcast
type BroadcastStats struct {
	TotalMessages   int64 `json:"total_messages"`
	SuccessMessages int64 `json:"success_messages"`
	FailedMessages  int64 `json:"failed_messages"`
	DroppedMessages int64 `json:"dropped_messages"`
	AvgDeliveryTime int64 `json:"avg_delivery_time"` // microseconds
	ActiveWorkers   int32 `json:"active_workers"`
}

// NewGroupManager khởi tạo GroupManager
func NewGroupManager() *GroupManager {
	return &GroupManager{}
}

// NewBroadcastManager khởi tạo BroadcastManager
func NewBroadcastManager(cm *ConnectionManager, workerCount int) *BroadcastManager {
	bm := &BroadcastManager{
		connectionManager: cm,
		groupManager:      NewGroupManager(),
		stats:             &BroadcastStats{},
		messageQueue:      make(chan *BroadcastMessage, 100000), // Buffer lớn
		shutdown:          make(chan struct{}),
		workerCount:       workerCount,
	}

	bm.startWorkers()
	return bm
}

// startWorkers khởi động worker xử lý broadcast
func (bm *BroadcastManager) startWorkers() {
	for i := 0; i < bm.workerCount; i++ {
		bm.workersWg.Add(1)
		go bm.broadcastWorker(i)
	}
	log.Printf("Started %d broadcast workers", bm.workerCount)
}

// broadcastWorker xử lý broadcast message
func (bm *BroadcastManager) broadcastWorker(workerID int) {
	defer bm.workersWg.Done()

	atomic.AddInt32(&bm.stats.ActiveWorkers, 1)
	defer atomic.AddInt32(&bm.stats.ActiveWorkers, -1)

	for {
		select {
		case msg := <-bm.messageQueue:
			if msg == nil {
				continue
			}

			startTime := time.Now()
			success := bm.processBroadcastMessage(msg)
			deliveryTime := time.Since(startTime).Microseconds()

			// Update statistics
			atomic.AddInt64(&bm.stats.TotalMessages, 1)
			if success {
				atomic.AddInt64(&bm.stats.SuccessMessages, 1)

				// Update average delivery time (moving average)
				oldAvg := atomic.LoadInt64(&bm.stats.AvgDeliveryTime)
				newAvg := (oldAvg*99 + deliveryTime) / 100
				atomic.StoreInt64(&bm.stats.AvgDeliveryTime, newAvg)
			} else {
				atomic.AddInt64(&bm.stats.FailedMessages, 1)
			}

		case <-bm.shutdown:
			return
		}
	}
}

// processBroadcastMessage xử lý một message broadcast
func (bm *BroadcastManager) processBroadcastMessage(msg *BroadcastMessage) bool {
	// Format message thành SSE format
	formattedMsg := bm.formatSSEMessage(msg)
	if formattedMsg == nil {
		return false
	}

	var successCount int64

	// Xác định target clients
	if msg.Target != nil {
		if msg.Target.All {
			// Broadcast to all clients
			successCount = bm.broadcastToAll(formattedMsg, msg.Target.Exclude)
		} else if len(msg.Target.ClientIDs) > 0 {
			// Broadcast to specific clients
			successCount = bm.broadcastToClients(msg.Target.ClientIDs, formattedMsg)
		} else if len(msg.Target.Groups) > 0 {
			// Broadcast to groups
			successCount = bm.broadcastToGroups(msg.Target.Groups, formattedMsg, msg.Target.Exclude)
		}
	} else {
		// Default: broadcast to all
		successCount = bm.broadcastToAll(formattedMsg, nil)
	}

	return successCount > 0
}

// formatSSEMessage format message thành SSE format
func (bm *BroadcastManager) formatSSEMessage(msg *BroadcastMessage) []byte {
	var formatted []byte

	if msg.Event != "" && len(msg.Data) > 0 {
		formatted = []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", msg.Event, msg.Data))
	} else if msg.Message != "" {
		formatted = []byte(fmt.Sprintf("data: %s\n\n", msg.Message))
	} else if len(msg.Data) > 0 {
		formatted = []byte(fmt.Sprintf("data: %s\n\n", msg.Data))
	} else {
		return nil
	}

	return formatted
}

// broadcastToAll gửi message đến tất cả clients
func (bm *BroadcastManager) broadcastToAll(message []byte, exclude []string) int64 {
	var successCount int64
	excludeMap := make(map[string]bool)

	// Tạo map exclude để lookup nhanh
	for _, id := range exclude {
		excludeMap[id] = true
	}

	// Dùng sync.Map.Range để lặp qua tất cả clients
	bm.connectionManager.clients.Range(func(key, value interface{}) bool {
		clientID := key.(string)
		client := value.(*Client)

		// Kiểm tra exclude
		if _, excluded := excludeMap[clientID]; excluded {
			return true
		}

		// Gửi message đến client
		select {
		case client.Messages <- message:
			atomic.AddInt64(&successCount, 1)
		default:
			// Buffer đầy, bỏ qua client này
			// Có thể log hoặc xử lý retry ở đây
		}

		return true
	})

	return successCount
}

// broadcastToClients gửi message đến specific clients
func (bm *BroadcastManager) broadcastToClients(clientIDs []string, message []byte) int64 {
	var successCount int64

	for _, clientID := range clientIDs {
		if clientInterface, ok := bm.connectionManager.clients.Load(clientID); ok {
			client := clientInterface.(*Client)

			select {
			case client.Messages <- message:
				atomic.AddInt64(&successCount, 1)
			default:
				// Buffer full
			}
		}
	}

	return successCount
}

// broadcastToGroups gửi message đến groups
func (bm *BroadcastManager) broadcastToGroups(groupNames []string, message []byte, exclude []string) int64 {
	var totalSuccess int64
	excludeMap := make(map[string]bool)

	for _, id := range exclude {
		excludeMap[id] = true
	}

	for _, groupName := range groupNames {
		if groupInterface, ok := bm.groupManager.groups.Load(groupName); ok {
			group := groupInterface.(*ClientGroup)

			group.mu.RLock()
			group.Clients.Range(func(key, value interface{}) bool {
				clientID := key.(string)
				client := value.(*Client)

				if _, excluded := excludeMap[clientID]; excluded {
					return true
				}

				select {
				case client.Messages <- message:
					atomic.AddInt64(&totalSuccess, 1)
				default:
					// Buffer full
				}

				return true
			})
			group.mu.RUnlock()
		}
	}

	return totalSuccess
}

// Broadcast gửi message broadcast
func (bm *BroadcastManager) Broadcast(msg *BroadcastMessage) bool {
	// Set timestamp và ID nếu chưa có
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now()
	}
	if msg.ID == "" {
		msg.ID = generateMessageID()
	}

	// Đưa vào queue xử lý
	select {
	case bm.messageQueue <- msg:
		return true
	default:
		// Queue đầy, drop message
		atomic.AddInt64(&bm.stats.DroppedMessages, 1)
		return false
	}
}

// CreateGroup tạo group mới
func (gm *GroupManager) CreateGroup(name string) *ClientGroup {
	group := &ClientGroup{
		Name:    name,
		Clients: sync.Map{},
		Created: time.Now(),
	}

	gm.groups.Store(name, group)
	return group
}

// AddClientToGroup thêm client vào group
func (gm *GroupManager) AddClientToGroup(groupName, clientID string, client *Client) bool {
	groupInterface, ok := gm.groups.Load(groupName)
	if !ok {
		// Tự động tạo group nếu chưa tồn tại
		group := gm.CreateGroup(groupName)
		group.Clients.Store(clientID, client)
		return true
	}

	group := groupInterface.(*ClientGroup)
	group.Clients.Store(clientID, client)
	return true
}

// RemoveClientFromGroup xóa client khỏi group
func (gm *GroupManager) RemoveClientFromGroup(groupName, clientID string) bool {
	if groupInterface, ok := gm.groups.Load(groupName); ok {
		group := groupInterface.(*ClientGroup)
		group.Clients.Delete(clientID)
		return true
	}
	return false
}

// RemoveClientFromAllGroups xóa client khỏi tất cả groups
func (gm *GroupManager) RemoveClientFromAllGroups(clientID string) {
	gm.groups.Range(func(key, value interface{}) bool {
		group := value.(*ClientGroup)
		group.Clients.Delete(clientID)
		return true
	})
}

// GetGroupMembers lấy danh sách member trong group
func (gm *GroupManager) GetGroupMembers(groupName string) []string {
	var members []string

	if groupInterface, ok := gm.groups.Load(groupName); ok {
		group := groupInterface.(*ClientGroup)

		group.Clients.Range(func(key, value interface{}) bool {
			members = append(members, key.(string))
			return true
		})
	}

	return members
}

// GetGroups lấy danh sách tất cả groups
func (gm *GroupManager) GetGroups() []string {
	var groups []string

	gm.groups.Range(func(key, value interface{}) bool {
		groups = append(groups, key.(string))
		return true
	})

	return groups
}

// GetStats lấy broadcast statistics
func (bm *BroadcastManager) GetStats() BroadcastStats {
	return BroadcastStats{
		TotalMessages:   atomic.LoadInt64(&bm.stats.TotalMessages),
		SuccessMessages: atomic.LoadInt64(&bm.stats.SuccessMessages),
		FailedMessages:  atomic.LoadInt64(&bm.stats.FailedMessages),
		DroppedMessages: atomic.LoadInt64(&bm.stats.DroppedMessages),
		AvgDeliveryTime: atomic.LoadInt64(&bm.stats.AvgDeliveryTime),
		ActiveWorkers:   atomic.LoadInt32(&bm.stats.ActiveWorkers),
	}
}

// Shutdown dừng BroadcastManager
func (bm *BroadcastManager) Shutdown() {
	close(bm.shutdown)
	bm.workersWg.Wait()
	close(bm.messageQueue)
}

// Helper function
func generateMessageID() string {
	return fmt.Sprintf("msg_%d_%d", time.Now().UnixNano(), atomic.AddInt64(&msgCounter, 1))
}

var msgCounter int64

// BroadcastWorkerPool quản lý pool của workers
type BroadcastWorkerPool struct {
	workers    []*broadcastWorker
	jobQueue   chan *BroadcastMessage
	workerPool chan chan *BroadcastMessage
	maxWorkers int
	quit       chan bool
}

type broadcastWorker struct {
	ID         int
	workerPool chan chan *BroadcastMessage
	jobChannel chan *BroadcastMessage
	quit       chan bool
	bm         *BroadcastManager
}

// NewBroadcastWorkerPool tạo worker pool mới
func NewBroadcastWorkerPool(bm *BroadcastManager, maxWorkers, maxQueue int) *BroadcastWorkerPool {
	pool := &BroadcastWorkerPool{
		workers:    make([]*broadcastWorker, maxWorkers),
		jobQueue:   make(chan *BroadcastMessage, maxQueue),
		workerPool: make(chan chan *BroadcastMessage, maxWorkers),
		maxWorkers: maxWorkers,
		quit:       make(chan bool),
	}

	for i := 0; i < maxWorkers; i++ {
		worker := newBroadcastWorker(i, pool.workerPool, bm)
		pool.workers[i] = worker
		worker.start()
	}

	go pool.dispatch()
	return pool
}

func newBroadcastWorker(id int, workerPool chan chan *BroadcastMessage, bm *BroadcastManager) *broadcastWorker {
	return &broadcastWorker{
		ID:         id,
		workerPool: workerPool,
		jobChannel: make(chan *BroadcastMessage),
		quit:       make(chan bool),
		bm:         bm,
	}
}

func (w *broadcastWorker) start() {
	go func() {
		for {
			// Register worker vào pool
			w.workerPool <- w.jobChannel

			select {
			case job := <-w.jobChannel:
				// Process job
				w.bm.processBroadcastMessage(job)

			case <-w.quit:
				return
			}
		}
	}()
}

func (w *broadcastWorker) stop() {
	w.quit <- true
}

func (pool *BroadcastWorkerPool) dispatch() {
	for {
		select {
		case job := <-pool.jobQueue:
			// Lấy worker từ pool
			jobChannel := <-pool.workerPool
			// Gửi job đến worker
			jobChannel <- job

		case <-pool.quit:
			return
		}
	}
}

func (pool *BroadcastWorkerPool) Submit(job *BroadcastMessage) bool {
	select {
	case pool.jobQueue <- job:
		return true
	default:
		// Queue đầy
		return false
	}
}

func (pool *BroadcastWorkerPool) Shutdown() {
	pool.quit <- true
	for _, worker := range pool.workers {
		worker.stop()
	}
}
