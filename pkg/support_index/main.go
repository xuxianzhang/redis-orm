/*
* Author : xuxia
* Group  : vGPU
* Date   : 2025/11/5 上午12:40
 */
package main

import (
	"context"
	"fmt"
	"log"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/rueidis"
)

// ============================ 配置和常量 ============================

const (
	DefaultLockTimeout    = 5 * time.Second
	DefaultLockRetryDelay = 100 * time.Millisecond
	DefaultMaxRetries     = 3
	ConnectionPoolSize    = 100
)

type IndexType string

const (
	IndexTypePrimary IndexType = "PRIMARY"
	IndexTypeUnique  IndexType = "UNIQUE"
	IndexTypeNormal  IndexType = "NORMAL"
)

type Config struct {
	RedisAddr          string
	LockTimeout        time.Duration
	LockRetryDelay     time.Duration
	MaxRetries         int
	ConnectionPoolSize int
}

func DefaultConfig() *Config {
	return &Config{
		RedisAddr:          "localhost:6379",
		LockTimeout:        DefaultLockTimeout,
		LockRetryDelay:     DefaultLockRetryDelay,
		MaxRetries:         DefaultMaxRetries,
		ConnectionPoolSize: ConnectionPoolSize,
	}
}

// ============================ 核心数据结构 ============================

type QueryBuilder struct {
	table      string
	conditions []Condition
	orders     []Order
	limit      int
	offset     int
	fields     []string
	engine     *RedisQueryEngine
}

type Condition struct {
	field    string
	operator string
	value    interface{}
	logic    string
}

type Order struct {
	field string
	desc  bool
}

type IndexDefinition struct {
	Name   string
	Type   IndexType
	Fields []string
	Table  string
	Unique bool
}

type DataModel interface {
	GetTableName() string
	GetPrimaryKey() string
	GetIndexes() []IndexDefinition
	ToMap() map[string]interface{}
	FromMap(data map[string]interface{}) error
}

// User 用户模型
type User struct {
	ID       int    `redis:"id" json:"id"`
	Name     string `redis:"name" json:"name"`
	Email    string `redis:"email" json:"email"`
	Age      int    `redis:"age" json:"age"`
	Status   string `redis:"status" json:"status"`
	CreateAt int64  `redis:"create_at" json:"create_at"`
	UpdateAt int64  `redis:"update_at" json:"update_at"`
}

func (u *User) GetTableName() string {
	return "users"
}

func (u *User) GetPrimaryKey() string {
	return "id"
}

func (u *User) GetIndexes() []IndexDefinition {
	return []IndexDefinition{
		{
			Name:   "PRIMARY",
			Type:   IndexTypePrimary,
			Fields: []string{"id"},
			Table:  "users",
			Unique: true,
		},
		{
			Name:   "idx_email_unique",
			Type:   IndexTypeUnique,
			Fields: []string{"email"},
			Table:  "users",
			Unique: true,
		},
		{
			Name:   "idx_name_age_unique",
			Type:   IndexTypeUnique,
			Fields: []string{"name", "age"},
			Table:  "users",
			Unique: true,
		},
		{
			Name:   "idx_status",
			Type:   IndexTypeNormal,
			Fields: []string{"status"},
			Table:  "users",
			Unique: false,
		},
		{
			Name:   "idx_create_at",
			Type:   IndexTypeNormal,
			Fields: []string{"create_at"},
			Table:  "users",
			Unique: false,
		},
	}
}

func (u *User) ToMap() map[string]interface{} {
	return map[string]interface{}{
		"id":        u.ID,
		"name":      u.Name,
		"email":     u.Email,
		"age":       u.Age,
		"status":    u.Status,
		"create_at": u.CreateAt,
		"update_at": u.UpdateAt,
	}
}

func (u *User) FromMap(data map[string]interface{}) error {
	if id, ok := data["id"].(int64); ok {
		u.ID = int(id)
	} else if id, ok := data["id"].(int); ok {
		u.ID = id
	} else if id, ok := data["id"].(string); ok {
		if intVal, err := strconv.Atoi(id); err == nil {
			u.ID = intVal
		}
	}

	if name, ok := data["name"].(string); ok {
		u.Name = name
	}
	if email, ok := data["email"].(string); ok {
		u.Email = email
	}

	if age, ok := data["age"].(int64); ok {
		u.Age = int(age)
	} else if age, ok := data["age"].(int); ok {
		u.Age = age
	} else if age, ok := data["age"].(string); ok {
		if intVal, err := strconv.Atoi(age); err == nil {
			u.Age = intVal
		}
	}

	if status, ok := data["status"].(string); ok {
		u.Status = status
	}

	if createAt, ok := data["create_at"].(int64); ok {
		u.CreateAt = createAt
	} else if createAt, ok := data["create_at"].(string); ok {
		if intVal, err := strconv.ParseInt(createAt, 10, 64); err == nil {
			u.CreateAt = intVal
		}
	}

	if updateAt, ok := data["update_at"].(int64); ok {
		u.UpdateAt = updateAt
	} else if updateAt, ok := data["update_at"].(string); ok {
		if intVal, err := strconv.ParseInt(updateAt, 10, 64); err == nil {
			u.UpdateAt = intVal
		}
	}
	return nil
}

// Product 产品模型 - 演示多模型支持
type Product struct {
	ID          int     `redis:"id" json:"id"`
	Name        string  `redis:"name" json:"name"`
	Price       float64 `redis:"price" json:"price"`
	Stock       int     `redis:"stock" json:"stock"`
	Category    string  `redis:"category" json:"category"`
	IsAvailable bool    `redis:"is_available" json:"is_available"`
	CreateAt    int64   `redis:"create_at" json:"create_at"`
	UpdateAt    int64   `redis:"update_at" json:"update_at"`
}

func (p *Product) GetTableName() string {
	return "products"
}

func (p *Product) GetPrimaryKey() string {
	return "id"
}

func (p *Product) GetIndexes() []IndexDefinition {
	return []IndexDefinition{
		{
			Name:   "PRIMARY",
			Type:   IndexTypePrimary,
			Fields: []string{"id"},
			Table:  "products",
			Unique: true,
		},
		{
			Name:   "idx_name_unique",
			Type:   IndexTypeUnique,
			Fields: []string{"name"},
			Table:  "products",
			Unique: true,
		},
		{
			Name:   "idx_category",
			Type:   IndexTypeNormal,
			Fields: []string{"category"},
			Table:  "products",
			Unique: false,
		},
		{
			Name:   "idx_price",
			Type:   IndexTypeNormal,
			Fields: []string{"price"},
			Table:  "products",
			Unique: false,
		},
		{
			Name:   "idx_available",
			Type:   IndexTypeNormal,
			Fields: []string{"is_available"},
			Table:  "products",
			Unique: false,
		},
	}
}

func (p *Product) ToMap() map[string]interface{} {
	return map[string]interface{}{
		"id":           p.ID,
		"name":         p.Name,
		"price":        p.Price,
		"stock":        p.Stock,
		"category":     p.Category,
		"is_available": p.IsAvailable,
		"create_at":    p.CreateAt,
		"update_at":    p.UpdateAt,
	}
}

func (p *Product) FromMap(data map[string]interface{}) error {
	if id, ok := data["id"].(int64); ok {
		p.ID = int(id)
	} else if id, ok := data["id"].(int); ok {
		p.ID = id
	} else if id, ok := data["id"].(string); ok {
		if intVal, err := strconv.Atoi(id); err == nil {
			p.ID = intVal
		}
	}

	if name, ok := data["name"].(string); ok {
		p.Name = name
	}

	if price, ok := data["price"].(float64); ok {
		p.Price = price
	} else if price, ok := data["price"].(string); ok {
		if floatVal, err := strconv.ParseFloat(price, 64); err == nil {
			p.Price = floatVal
		}
	}

	if stock, ok := data["stock"].(int64); ok {
		p.Stock = int(stock)
	} else if stock, ok := data["stock"].(int); ok {
		p.Stock = stock
	} else if stock, ok := data["stock"].(string); ok {
		if intVal, err := strconv.Atoi(stock); err == nil {
			p.Stock = intVal
		}
	}

	if category, ok := data["category"].(string); ok {
		p.Category = category
	}

	if isAvailable, ok := data["is_available"].(bool); ok {
		p.IsAvailable = isAvailable
	} else if isAvailable, ok := data["is_available"].(string); ok {
		p.IsAvailable = strings.ToLower(isAvailable) == "true"
	}

	if createAt, ok := data["create_at"].(int64); ok {
		p.CreateAt = createAt
	} else if createAt, ok := data["create_at"].(string); ok {
		if intVal, err := strconv.ParseInt(createAt, 10, 64); err == nil {
			p.CreateAt = intVal
		}
	}

	if updateAt, ok := data["update_at"].(int64); ok {
		p.UpdateAt = updateAt
	} else if updateAt, ok := data["update_at"].(string); ok {
		if intVal, err := strconv.ParseInt(updateAt, 10, 64); err == nil {
			p.UpdateAt = intVal
		}
	}
	return nil
}

// ============================ 分布式锁 ============================

type DistributedLock struct {
	client rueidis.Client
	key    string
	value  string
	expiry time.Duration
	ctx    context.Context
}

func (dl *DistributedLock) Acquire() error {
	for i := 0; i < 3; i++ {
		cmd := dl.client.B().Set().Key(dl.key).Value(dl.value).Nx().Ex(dl.expiry).Build()
		result, err := dl.client.Do(dl.ctx, cmd).ToString()
		if err != nil {
			return err
		}
		if result == "OK" {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("failed to acquire lock: %s", dl.key)
}

func (dl *DistributedLock) Release() error {
	luaScript := `
	if redis.call("get", KEYS[1]) == ARGV[1] then
		return redis.call("del", KEYS[1])
	else
		return 0
	end
	`
	cmd := dl.client.B().Eval().Script(luaScript).Numkeys(1).Key(dl.key).Arg(dl.value).Build()
	_, err := dl.client.Do(dl.ctx, cmd).ToInt64()
	return err
}

// ============================ Redis事务实现 ============================

type RedisTransaction struct {
	client   rueidis.Client
	ctx      context.Context
	watched  []string
	commands []rueidis.Completed
}

func (rt *RedisTransaction) Watch(keys ...string) error {
	for _, key := range keys {
		cmd := rt.client.B().Watch().Key(key).Build()
		if err := rt.client.Do(rt.ctx, cmd).Error(); err != nil {
			return err
		}
		rt.watched = append(rt.watched, key)
	}
	return nil
}

func (rt *RedisTransaction) Exists(key string) (bool, error) {
	cmd := rt.client.B().Exists().Key(key).Build()
	result, err := rt.client.Do(rt.ctx, cmd).ToInt64()
	return result > 0, err
}

func (rt *RedisTransaction) Get(key string) (string, error) {
	cmd := rt.client.B().Get().Key(key).Build()
	return rt.client.Do(rt.ctx, cmd).ToString()
}

func (rt *RedisTransaction) Set(key, value string) error {
	cmd := rt.client.B().Set().Key(key).Value(value).Build()
	rt.commands = append(rt.commands, cmd)
	return nil
}

func (rt *RedisTransaction) HSet(key string, data map[string]interface{}) error {
	cmd := rt.client.B().Hset().Key(key).FieldValue()
	for field, value := range data {
		cmd = cmd.FieldValue(field, fmt.Sprintf("%v", value))
	}
	rt.commands = append(rt.commands, cmd.Build())
	return nil
}

func (rt *RedisTransaction) Del(key string) error {
	cmd := rt.client.B().Del().Key(key).Build()
	rt.commands = append(rt.commands, cmd)
	return nil
}

func (rt *RedisTransaction) Exec() error {
	if len(rt.commands) == 0 {
		return nil
	}

	// 使用 MULTI/EXEC 事务
	multiCmd := rt.client.B().Multi().Build()
	if err := rt.client.Do(rt.ctx, multiCmd).Error(); err != nil {
		return err
	}

	for _, cmd := range rt.commands {
		if err := rt.client.Do(rt.ctx, cmd).Error(); err != nil {
			// 回滚
			rt.client.Do(rt.ctx, rt.client.B().Discard().Build())
			return err
		}
	}

	execCmd := rt.client.B().Exec().Build()
	_, err := rt.client.Do(rt.ctx, execCmd).ToArray()
	return err
}

func (rt *RedisTransaction) Close() {
	// 取消监视
	if len(rt.watched) > 0 {
		rt.client.Do(rt.ctx, rt.client.B().Unwatch().Build())
	}
}

// ============================ 索引管理器 ============================

type IndexManager struct {
	engine       *RedisQueryEngine
	indexes      *sync.Map
	tableIndexes *sync.Map
	config       *Config
}

func NewIndexManager(engine *RedisQueryEngine, config *Config) *IndexManager {
	return &IndexManager{
		engine:       engine,
		indexes:      &sync.Map{},
		tableIndexes: &sync.Map{},
		config:       config,
	}
}

func (im *IndexManager) RegisterModel(model DataModel) error {
	table := model.GetTableName()
	indexes := model.GetIndexes()

	// 检查是否已经注册
	if _, loaded := im.tableIndexes.LoadOrStore(table, true); loaded {
		return nil
	}

	// 注册索引
	for _, index := range indexes {
		index.Table = table
		im.indexes.Store(index.Name, &index)
	}

	log.Printf("注册模型: 表=%s, 索引数=%d", table, len(indexes))
	return nil
}

func (im *IndexManager) GetTableIndexes(table string) []*IndexDefinition {
	var result []*IndexDefinition

	im.indexes.Range(func(key, value interface{}) bool {
		index := value.(*IndexDefinition)
		if index.Table == table {
			result = append(result, index)
		}
		return true
	})

	return result
}

func (im *IndexManager) buildIndexKey(index *IndexDefinition, values map[string]interface{}) string {
	var keyParts []string

	for _, field := range index.Fields {
		if value, exists := values[field]; exists {
			strValue := strings.TrimSpace(fmt.Sprintf("%v", value))
			keyParts = append(keyParts, strValue)
		} else {
			keyParts = append(keyParts, "")
		}
	}

	return fmt.Sprintf("idx:%s:%s:%s", index.Table, index.Name, strings.Join(keyParts, ":"))
}

func (im *IndexManager) CheckUniqueConstraint(table string, data map[string]interface{}, excludeID interface{}) error {
	indexes := im.GetTableIndexes(table)

	transaction := im.engine.BeginTransaction()
	defer transaction.Close()

	// 监视所有相关的索引键
	for _, index := range indexes {
		if index.Unique {
			indexKey := im.buildIndexKey(index, data)
			if err := transaction.Watch(indexKey); err != nil {
				return err
			}
		}
	}

	// 检查唯一约束
	for _, index := range indexes {
		if index.Unique {
			indexKey := im.buildIndexKey(index, data)
			exists, err := transaction.Exists(indexKey)
			if err != nil {
				return fmt.Errorf("检查唯一约束失败: %v", err)
			}

			if exists {
				if excludeID != nil {
					recordID, err := transaction.Get(indexKey)
					if err == nil && recordID != fmt.Sprintf("%v", excludeID) {
						return fmt.Errorf("唯一约束冲突: 索引 %s 已存在", index.Name)
					}
				} else {
					return fmt.Errorf("唯一约束冲突: 索引 %s 已存在", index.Name)
				}
			}
		}
	}

	return nil
}

func (im *IndexManager) CreateIndexes(table string, data map[string]interface{}, recordID string) error {
	indexes := im.GetTableIndexes(table)

	transaction := im.engine.BeginTransaction()
	defer transaction.Close()

	for _, index := range indexes {
		indexKey := im.buildIndexKey(index, data)
		if err := transaction.Set(indexKey, recordID); err != nil {
			return fmt.Errorf("创建索引失败 %s: %v", index.Name, err)
		}
	}

	return transaction.Exec()
}

func (im *IndexManager) DeleteIndexes(table string, data map[string]interface{}) error {
	indexes := im.GetTableIndexes(table)

	transaction := im.engine.BeginTransaction()
	defer transaction.Close()

	for _, index := range indexes {
		indexKey := im.buildIndexKey(index, data)
		if err := transaction.Del(indexKey); err != nil {
			return fmt.Errorf("删除索引失败 %s: %v", index.Name, err)
		}
	}

	return transaction.Exec()
}

func (im *IndexManager) FindByIndex(indexName string, values map[string]interface{}, model DataModel) error {
	value, exists := im.indexes.Load(indexName)
	if !exists {
		return fmt.Errorf("索引不存在: %s", indexName)
	}
	index := value.(*IndexDefinition)

	indexKey := im.buildIndexKey(index, values)

	cmd := im.engine.redisClient.B().Get().Key(indexKey).Build()
	recordID, err := im.engine.redisClient.Do(im.engine.ctx, cmd).ToString()
	if err != nil {
		return fmt.Errorf("索引查找失败: %v", err)
	}

	if recordID == "" {
		return fmt.Errorf("记录不存在")
	}

	recordKey := fmt.Sprintf("%s:%s", index.Table, recordID)
	cmd = im.engine.redisClient.B().Hgetall().Key(recordKey).Build()
	data, err := im.engine.redisClient.Do(im.engine.ctx, cmd).AsStrMap()
	if err != nil {
		return err
	}

	if len(data) == 0 {
		return fmt.Errorf("记录不存在")
	}

	return model.FromMap(convertMap(data))
}

// ============================ 数据管理器 ============================

type DataManager struct {
	engine *RedisQueryEngine
	config *Config
}

func NewDataManager(engine *RedisQueryEngine, config *Config) *DataManager {
	return &DataManager{
		engine: engine,
		config: config,
	}
}

func (dm *DataManager) Create(model DataModel) error {
	return dm.createWithRetry(model, 0)
}

func (dm *DataManager) createWithRetry(model DataModel, retryCount int) error {
	data := model.ToMap()
	table := model.GetTableName()
	primaryKey := model.GetPrimaryKey()

	// 设置时间戳
	now := time.Now().Unix()
	if data["create_at"] == nil {
		data["create_at"] = now
	}
	data["update_at"] = now
	model.FromMap(data) // 更新模型数据

	lockKey := fmt.Sprintf("%s:create:%v", table, data[primaryKey])
	lock := dm.engine.NewDistributedLock(lockKey)

	if err := lock.Acquire(); err != nil {
		return fmt.Errorf("获取锁失败: %v", err)
	}
	defer lock.Release()

	transaction := dm.engine.BeginTransaction()
	defer transaction.Close()

	if err := transaction.Watch(fmt.Sprintf("%s:%v", table, data[primaryKey])); err != nil {
		return err
	}

	if err := dm.engine.indexManager.CheckUniqueConstraint(table, data, nil); err != nil {
		return err
	}

	recordKey := fmt.Sprintf("%s:%v", table, data[primaryKey])
	if err := transaction.HSet(recordKey, data); err != nil {
		return err
	}

	recordID := fmt.Sprintf("%v", data[primaryKey])
	if err := dm.engine.indexManager.CreateIndexes(table, data, recordID); err != nil {
		return err
	}

	if err := transaction.Exec(); err != nil {
		if retryCount < dm.config.MaxRetries {
			time.Sleep(time.Duration(retryCount+1) * dm.config.LockRetryDelay)
			return dm.createWithRetry(model, retryCount+1)
		}
		return err
	}

	return nil
}

func (dm *DataManager) BatchCreate(models []DataModel) error {
	if len(models) == 0 {
		return nil
	}

	table := models[0].GetTableName()
	lock := dm.engine.NewDistributedLock(fmt.Sprintf("%s:batch", table))

	if err := lock.Acquire(); err != nil {
		return fmt.Errorf("获取批量操作锁失败: %v", err)
	}
	defer lock.Release()

	transaction := dm.engine.BeginTransaction()
	defer transaction.Close()

	// 监视所有相关键
	for _, model := range models {
		data := model.ToMap()
		recordKey := fmt.Sprintf("%s:%v", table, data[model.GetPrimaryKey()])
		if err := transaction.Watch(recordKey); err != nil {
			return err
		}

		if err := dm.engine.indexManager.CheckUniqueConstraint(table, data, nil); err != nil {
			return err
		}
	}

	// 执行批量操作
	for _, model := range models {
		data := model.ToMap()
		recordKey := fmt.Sprintf("%s:%v", table, data[model.GetPrimaryKey()])

		// 设置时间戳
		now := time.Now().Unix()
		if data["create_at"] == nil {
			data["create_at"] = now
		}
		data["update_at"] = now
		model.FromMap(data)

		if err := transaction.HSet(recordKey, data); err != nil {
			return err
		}

		recordID := fmt.Sprintf("%v", data[model.GetPrimaryKey()])
		if err := dm.engine.indexManager.CreateIndexes(table, data, recordID); err != nil {
			return err
		}
	}

	return transaction.Exec()
}

func (dm *DataManager) Update(model DataModel) error {
	return dm.updateWithRetry(model, 0)
}

func (dm *DataManager) updateWithRetry(model DataModel, retryCount int) error {
	data := model.ToMap()
	table := model.GetTableName()
	primaryKey := model.GetPrimaryKey()
	recordID := fmt.Sprintf("%v", data[primaryKey])

	// 设置更新时间戳
	data["update_at"] = time.Now().Unix()
	model.FromMap(data)

	lockKey := fmt.Sprintf("%s:update:%v", table, data[primaryKey])
	lock := dm.engine.NewDistributedLock(lockKey)

	if err := lock.Acquire(); err != nil {
		return fmt.Errorf("获取锁失败: %v", err)
	}
	defer lock.Release()

	transaction := dm.engine.BeginTransaction()
	defer transaction.Close()

	// 获取旧数据
	oldModel := reflect.New(reflect.TypeOf(model).Elem()).Interface().(DataModel)
	if err := dm.FindByID(table, data[primaryKey], oldModel); err != nil {
		return err
	}
	oldData := oldModel.ToMap()

	if err := dm.engine.indexManager.CheckUniqueConstraint(table, data, data[primaryKey]); err != nil {
		return err
	}

	if err := dm.engine.indexManager.DeleteIndexes(table, oldData); err != nil {
		return err
	}

	recordKey := fmt.Sprintf("%s:%v", table, data[primaryKey])
	if err := transaction.HSet(recordKey, data); err != nil {
		dm.engine.indexManager.CreateIndexes(table, oldData, recordID)
		return err
	}

	if err := dm.engine.indexManager.CreateIndexes(table, data, recordID); err != nil {
		transaction.HSet(recordKey, oldData)
		dm.engine.indexManager.CreateIndexes(table, oldData, recordID)
		return err
	}

	if err := transaction.Exec(); err != nil {
		if retryCount < dm.config.MaxRetries {
			time.Sleep(time.Duration(retryCount+1) * dm.config.LockRetryDelay)
			return dm.updateWithRetry(model, retryCount+1)
		}
		return err
	}

	return nil
}

func (dm *DataManager) Delete(model DataModel) error {
	data := model.ToMap()
	table := model.GetTableName()

	lockKey := fmt.Sprintf("%s:delete:%v", table, data[model.GetPrimaryKey()])
	lock := dm.engine.NewDistributedLock(lockKey)

	if err := lock.Acquire(); err != nil {
		return fmt.Errorf("获取锁失败: %v", err)
	}
	defer lock.Release()

	transaction := dm.engine.BeginTransaction()
	defer transaction.Close()

	if err := dm.engine.indexManager.DeleteIndexes(table, data); err != nil {
		return err
	}

	recordKey := fmt.Sprintf("%s:%v", table, data[model.GetPrimaryKey()])
	if err := transaction.Del(recordKey); err != nil {
		dm.engine.indexManager.CreateIndexes(table, data, fmt.Sprintf("%v", data[model.GetPrimaryKey()]))
		return err
	}

	return transaction.Exec()
}

func (dm *DataManager) FindByID(table string, id interface{}, model DataModel) error {
	key := fmt.Sprintf("%s:%v", table, id)
	cmd := dm.engine.redisClient.B().Hgetall().Key(key).Build()
	data, err := dm.engine.redisClient.Do(dm.engine.ctx, cmd).AsStrMap()
	if err != nil {
		return err
	}

	if len(data) == 0 {
		return fmt.Errorf("record not found")
	}

	return model.FromMap(convertMap(data))
}

func (dm *DataManager) FindByUniqueIndex(indexName string, fieldValues map[string]interface{}, model DataModel) error {
	return dm.engine.indexManager.FindByIndex(indexName, fieldValues, model)
}

// ============================ Redis查询引擎 ============================

type RedisQueryEngine struct {
	redisClient  rueidis.Client
	indexManager *IndexManager
	dataManager  *DataManager
	config       *Config
	ctx          context.Context
	cancel       context.CancelFunc
}

func NewRedisQueryEngine(config *Config) (*RedisQueryEngine, error) {
	if config == nil {
		config = DefaultConfig()
	}

	redisClient, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:      []string{config.RedisAddr},
		ConnWriteTimeout: 5 * time.Second,
		//DialTimeout:      5 * time.Second,
		BlockingPoolSize: config.ConnectionPoolSize,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %v", err)
	}

	if err := redisClient.Do(context.Background(), redisClient.B().Ping().Build()).Error(); err != nil {
		return nil, fmt.Errorf("Redis ping failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	engine := &RedisQueryEngine{
		redisClient: redisClient,
		config:      config,
		ctx:         ctx,
		cancel:      cancel,
	}

	engine.indexManager = NewIndexManager(engine, config)
	engine.dataManager = NewDataManager(engine, config)

	return engine, nil
}

func (e *RedisQueryEngine) Close() {
	if e.cancel != nil {
		e.cancel()
	}
	if e.redisClient != nil {
		e.redisClient.Close()
	}
}

func (e *RedisQueryEngine) RegisterModel(model DataModel) error {
	return e.indexManager.RegisterModel(model)
}

func (e *RedisQueryEngine) Query(table string) *QueryBuilder {
	return &QueryBuilder{
		table:  table,
		engine: e,
	}
}

func (e *RedisQueryEngine) NewDistributedLock(key string) *DistributedLock {
	return &DistributedLock{
		client: e.redisClient,
		key:    "lock:" + key,
		value:  fmt.Sprintf("%d", time.Now().UnixNano()),
		expiry: e.config.LockTimeout,
		ctx:    e.ctx,
	}
}

func (e *RedisQueryEngine) BeginTransaction() *RedisTransaction {
	return &RedisTransaction{
		client: e.redisClient,
		ctx:    e.ctx,
	}
}

// ============================ 查询构建器方法 ============================

func (qb *QueryBuilder) Where(field, operator string, value interface{}) *QueryBuilder {
	qb.conditions = append(qb.conditions, Condition{
		field:    field,
		operator: operator,
		value:    value,
		logic:    "AND",
	})
	return qb
}

func (qb *QueryBuilder) OrWhere(field, operator string, value interface{}) *QueryBuilder {
	qb.conditions = append(qb.conditions, Condition{
		field:    field,
		operator: operator,
		value:    value,
		logic:    "OR",
	})
	return qb
}

func (qb *QueryBuilder) In(field string, values []interface{}) *QueryBuilder {
	return qb.Where(field, "IN", values)
}

func (qb *QueryBuilder) NotIn(field string, values []interface{}) *QueryBuilder {
	return qb.Where(field, "NOT IN", values)
}

func (qb *QueryBuilder) Like(field string, value string) *QueryBuilder {
	return qb.Where(field, "LIKE", value)
}

func (qb *QueryBuilder) OrderBy(field string, desc ...bool) *QueryBuilder {
	isDesc := false
	if len(desc) > 0 {
		isDesc = desc[0]
	}
	qb.orders = append(qb.orders, Order{field: field, desc: isDesc})
	return qb
}

func (qb *QueryBuilder) Limit(limit int) *QueryBuilder {
	qb.limit = limit
	return qb
}

func (qb *QueryBuilder) Offset(offset int) *QueryBuilder {
	qb.offset = offset
	return qb
}

func (qb *QueryBuilder) Select(fields ...string) *QueryBuilder {
	qb.fields = fields
	return qb
}

func (qb *QueryBuilder) Find(model DataModel) ([]interface{}, error) {
	return qb.engine.find(qb, model)
}

// ============================ 查询执行 ============================

func (e *RedisQueryEngine) find(qb *QueryBuilder, model DataModel) ([]interface{}, error) {
	pattern := fmt.Sprintf("%s:*", qb.table)
	cmd := e.redisClient.B().Keys().Pattern(pattern).Build()
	keysResult, err := e.redisClient.Do(e.ctx, cmd).ToArray()
	if err != nil {
		return nil, err
	}

	keys := make([]string, 0, len(keysResult))
	for _, key := range keysResult {
		if str, err := key.ToString(); err == nil {
			keys = append(keys, str)
		}
	}

	var results []interface{}

	for _, key := range keys {
		cmd := e.redisClient.B().Hgetall().Key(key).Build()
		data, err := e.redisClient.Do(e.ctx, cmd).AsStrMap()
		if err != nil {
			continue
		}

		if len(data) == 0 {
			continue
		}

		newModel := reflect.New(reflect.TypeOf(model).Elem()).Interface().(DataModel)
		if err := newModel.FromMap(convertMap(data)); err != nil {
			continue
		}

		if e.matchesConditions(newModel, qb.conditions) {
			results = append(results, newModel)
		}
	}

	results = e.applySorting(results, qb.orders)

	if qb.limit > 0 {
		start := qb.offset
		end := start + qb.limit
		if end > len(results) {
			end = len(results)
		}
		if start < len(results) {
			results = results[start:end]
		} else {
			results = []interface{}{}
		}
	}

	return results, nil
}

func (e *RedisQueryEngine) matchesConditions(model DataModel, conditions []Condition) bool {
	if len(conditions) == 0 {
		return true
	}

	data := model.ToMap()
	result := true

	for _, cond := range conditions {
		fieldValue, exists := data[cond.field]
		if !exists {
			return false
		}

		matches := e.evaluateCondition(fieldValue, cond)

		if cond.logic == "OR" {
			result = result || matches
		} else {
			result = result && matches
		}
	}

	return result
}

func (e *RedisQueryEngine) evaluateCondition(fieldValue interface{}, cond Condition) bool {
	switch cond.operator {
	case "=":
		return fmt.Sprintf("%v", fieldValue) == fmt.Sprintf("%v", cond.value)
	case ">":
		return e.compareNumbers(fieldValue, cond.value) > 0
	case "<":
		return e.compareNumbers(fieldValue, cond.value) < 0
	case ">=":
		return e.compareNumbers(fieldValue, cond.value) >= 0
	case "<=":
		return e.compareNumbers(fieldValue, cond.value) <= 0
	case "LIKE":
		fieldStr := fmt.Sprintf("%v", fieldValue)
		pattern := fmt.Sprintf("%v", cond.value)
		return strings.Contains(fieldStr, strings.Trim(pattern, "%"))
	case "IN":
		values, ok := cond.value.([]interface{})
		if !ok {
			return false
		}
		for _, v := range values {
			if fmt.Sprintf("%v", fieldValue) == fmt.Sprintf("%v", v) {
				return true
			}
		}
		return false
	case "NOT IN":
		values, ok := cond.value.([]interface{})
		if !ok {
			return false
		}
		for _, v := range values {
			if fmt.Sprintf("%v", fieldValue) == fmt.Sprintf("%v", v) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (e *RedisQueryEngine) compareNumbers(a, b interface{}) int {
	aFloat := e.toFloat(a)
	bFloat := e.toFloat(b)

	if aFloat > bFloat {
		return 1
	} else if aFloat < bFloat {
		return -1
	}
	return 0
}

func (e *RedisQueryEngine) toFloat(value interface{}) float64 {
	switch v := value.(type) {
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case float64:
		return v
	case string:
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
		return 0
	default:
		return 0
	}
}

func (e *RedisQueryEngine) applySorting(results []interface{}, orders []Order) []interface{} {
	if len(orders) == 0 {
		return results
	}

	for i := len(orders) - 1; i >= 0; i-- {
		order := orders[i]
		e.sortByField(results, order.field, order.desc)
	}

	return results
}

func (e *RedisQueryEngine) sortByField(results []interface{}, field string, desc bool) {
	for i := 0; i < len(results)-1; i++ {
		for j := 0; j < len(results)-i-1; j++ {
			model1 := results[j].(DataModel)
			model2 := results[j+1].(DataModel)
			data1 := model1.ToMap()
			data2 := model2.ToMap()

			value1 := e.toFloat(data1[field])
			value2 := e.toFloat(data2[field])

			shouldSwap := false
			if desc {
				shouldSwap = value1 < value2
			} else {
				shouldSwap = value1 > value2
			}

			if shouldSwap {
				results[j], results[j+1] = results[j+1], results[j]
			}
		}
	}
}

// ============================ 工具函数 ============================

func convertMap(redisMap map[string]string) map[string]interface{} {
	result := make(map[string]interface{})
	for k, v := range redisMap {
		if intVal, err := strconv.Atoi(v); err == nil {
			result[k] = intVal
		} else if floatVal, err := strconv.ParseFloat(v, 64); err == nil {
			result[k] = floatVal
		} else if boolVal, err := strconv.ParseBool(v); err == nil {
			result[k] = boolVal
		} else {
			result[k] = v
		}
	}
	return result
}

func cleanupTestData(engine *RedisQueryEngine) {
	patterns := []string{"users:*", "products:*", "idx:*", "lock:*"}

	for _, pattern := range patterns {
		cmd := engine.redisClient.B().Keys().Pattern(pattern).Build()
		keysResult, _ := engine.redisClient.Do(context.Background(), cmd).ToArray()
		for _, key := range keysResult {
			if keyStr, err := key.ToString(); err == nil {
				engine.redisClient.Do(context.Background(), engine.redisClient.B().Del().Key(keyStr).Build())
			}
		}
	}
}

// ============================ 丰富的测试用例 ============================

func runBasicTests(threadID int) {
	fmt.Printf("协程 %d: 开始基础功能测试\n", threadID)

	engine, err := NewRedisQueryEngine(DefaultConfig())
	if err != nil {
		fmt.Printf("协程 %d: 创建引擎失败: %v\n", threadID, err)
		return
	}
	defer engine.Close()

	// 注册多个模型
	engine.RegisterModel(&User{})
	engine.RegisterModel(&Product{})
	cleanupTestData(engine)

	dm := NewDataManager(engine, DefaultConfig())

	// 1. 基础CRUD测试
	fmt.Printf("协程 %d: 1. 基础CRUD测试\n", threadID)

	user := &User{
		ID:     threadID*1000 + 1,
		Name:   fmt.Sprintf("用户%d", threadID),
		Email:  fmt.Sprintf("user%d@example.com", threadID),
		Age:    25 + threadID,
		Status: "active",
	}

	if err := dm.Create(user); err != nil {
		fmt.Printf("协程 %d: 用户创建失败: %v\n", threadID, err)
		return
	}

	// 查询测试
	foundUser := &User{}
	if err := dm.FindByID("users", user.ID, foundUser); err != nil {
		fmt.Printf("协程 %d: 用户查询失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 用户查询成功: ID=%d, Name=%s\n", threadID, foundUser.ID, foundUser.Name)
	}

	// 更新测试
	user.Age = 30
	if err := dm.Update(user); err != nil {
		fmt.Printf("协程 %d: 用户更新失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 用户更新成功\n", threadID)
	}

	// 删除测试
	if err := dm.Delete(user); err != nil {
		fmt.Printf("协程 %d: 用户删除失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 用户删除成功\n", threadID)
	}

	// 2. 产品模型测试
	fmt.Printf("协程 %d: 2. 产品模型测试\n", threadID)

	product := &Product{
		ID:          threadID*1000 + 1,
		Name:        fmt.Sprintf("产品%d", threadID),
		Price:       99.99 + float64(threadID),
		Stock:       100,
		Category:    "电子产品",
		IsAvailable: true,
	}

	if err := dm.Create(product); err != nil {
		fmt.Printf("协程 %d: 产品创建失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 产品创建成功\n", threadID)
	}

	cleanupTestData(engine)
	fmt.Printf("协程 %d: 基础功能测试完成\n", threadID)
}

func runIndexTests(threadID int) {
	fmt.Printf("协程 %d: 开始索引测试\n", threadID)

	engine, err := NewRedisQueryEngine(DefaultConfig())
	if err != nil {
		fmt.Printf("协程 %d: 创建引擎失败: %v\n", threadID, err)
		return
	}
	defer engine.Close()

	engine.RegisterModel(&User{})
	cleanupTestData(engine)

	dm := NewDataManager(engine, DefaultConfig())

	// 1. 唯一索引约束测试
	fmt.Printf("协程 %d: 1. 唯一索引约束测试\n", threadID)

	user1 := &User{
		ID:     threadID*1000 + 1,
		Name:   fmt.Sprintf("张三%d", threadID),
		Email:  fmt.Sprintf("zhangsan%d@example.com", threadID),
		Age:    25,
		Status: "active",
	}

	user2 := &User{
		ID:     threadID*1000 + 2,
		Name:   fmt.Sprintf("张三%d", threadID), // 相同name，不同age，应该成功
		Email:  fmt.Sprintf("lisi%d@example.com", threadID),
		Age:    30,
		Status: "active",
	}

	user3 := &User{
		ID:     threadID*1000 + 3,
		Name:   fmt.Sprintf("张三%d", threadID), // 相同name和age，应该失败
		Email:  fmt.Sprintf("wangwu%d@example.com", threadID),
		Age:    25,
		Status: "active",
	}

	if err := dm.Create(user1); err != nil {
		fmt.Printf("协程 %d: 用户1创建失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 用户1创建成功\n", threadID)
	}

	if err := dm.Create(user2); err != nil {
		fmt.Printf("协程 %d: 用户2创建失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 用户2创建成功\n", threadID)
	}

	if err := dm.Create(user3); err != nil {
		fmt.Printf("协程 %d: 用户3创建失败(预期): %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 用户3创建成功\n", threadID)
	}

	// 2. 索引查找测试
	fmt.Printf("协程 %d: 2. 索引查找测试\n", threadID)

	foundUser := &User{}
	if err := dm.FindByUniqueIndex("idx_email_unique",
		map[string]interface{}{"email": user1.Email}, foundUser); err != nil {
		fmt.Printf("协程 %d: 邮箱索引查找失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 邮箱索引查找成功: ID=%d\n", threadID, foundUser.ID)
	}

	// 3. 复杂查询测试
	fmt.Printf("协程 %d: 3. 复杂查询测试\n", threadID)

	results, err := engine.Query("users").
		Where("age", ">", 20).
		Where("status", "=", "active").
		OrderBy("create_at", true).
		Limit(5).
		Find(&User{})

	if err != nil {
		fmt.Printf("协程 %d: 复杂查询失败: %v\n", threadID, err)
	} else {
		fmt.Printf("协程 %d: 复杂查询成功: 找到 %d 条记录\n", threadID, len(results))
	}

	cleanupTestData(engine)
	fmt.Printf("协程 %d: 索引测试完成\n", threadID)
}

func runPerformanceTests(threadID int) {
	fmt.Printf("协程 %d: 开始性能测试\n", threadID)

	engine, err := NewRedisQueryEngine(DefaultConfig())
	if err != nil {
		fmt.Printf("协程 %d: 创建引擎失败: %v\n", threadID, err)
		return
	}
	defer engine.Close()

	engine.RegisterModel(&User{})
	engine.RegisterModel(&Product{})
	cleanupTestData(engine)

	dm := NewDataManager(engine, DefaultConfig())

	// 1. 批量创建性能测试
	fmt.Printf("协程 %d: 1. 批量创建性能测试\n", threadID)

	start := time.Now()
	var users []DataModel
	for i := 0; i < 50; i++ {
		user := &User{
			ID:     threadID*10000 + i,
			Name:   fmt.Sprintf("批量用户%d-%d", threadID, i),
			Email:  fmt.Sprintf("batch%d_%d@example.com", threadID, i),
			Age:    20 + i%30,
			Status: "active",
		}
		users = append(users, user)
	}

	if err := dm.BatchCreate(users); err != nil {
		fmt.Printf("协程 %d: 批量创建失败: %v\n", threadID, err)
	} else {
		duration := time.Since(start)
		fmt.Printf("协程 %d: 批量创建50个用户耗时: %v\n", threadID, duration)
	}

	// 2. 并发查询测试
	fmt.Printf("协程 %d: 2. 并发查询测试\n", threadID)

	start = time.Now()
	var wg sync.WaitGroup
	queryErrors := make(chan error, 10)

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(queryID int) {
			defer wg.Done()
			results, err := engine.Query("users").
				Where("age", ">", 25).
				Where("status", "=", "active").
				Limit(10).
				Find(&User{})
			if err != nil {
				queryErrors <- err
			} else {
				fmt.Printf("协程 %d-查询%d: 找到 %d 条记录\n", threadID, queryID, len(results))
			}
		}(i)
	}

	wg.Wait()
	close(queryErrors)

	duration := time.Since(start)
	fmt.Printf("协程 %d: 10个并发查询耗时: %v\n", threadID, duration)

	// 3. 压力测试 - 混合操作
	fmt.Printf("协程 %d: 3. 混合操作压力测试\n", threadID)

	start = time.Now()
	var pressureWG sync.WaitGroup
	pressureErrors := make(chan error, 20)

	for i := 0; i < 10; i++ {
		pressureWG.Add(1)
		go func(opID int) {
			defer pressureWG.Done()
			// 创建操作
			user := &User{
				ID:     threadID*100000 + opID,
				Name:   fmt.Sprintf("压力用户%d-%d", threadID, opID),
				Email:  fmt.Sprintf("stress%d_%d@example.com", threadID, opID),
				Age:    25,
				Status: "active",
			}
			if err := dm.Create(user); err != nil {
				pressureErrors <- fmt.Errorf("创建失败: %v", err)
				return
			}

			// 更新操作
			user.Age = 30
			if err := dm.Update(user); err != nil {
				pressureErrors <- fmt.Errorf("更新失败: %v", err)
				return
			}

			// 查询操作
			if _, err := engine.Query("users").
				Where("id", "=", user.ID).
				Find(&User{}); err != nil {
				pressureErrors <- fmt.Errorf("查询失败: %v", err)
				return
			}
		}(i)
	}

	pressureWG.Wait()
	close(pressureErrors)

	duration = time.Since(start)
	fmt.Printf("协程 %d: 混合操作压力测试耗时: %v\n", threadID, duration)

	// 检查错误
	for err := range pressureErrors {
		fmt.Printf("协程 %d: 压力测试错误: %v\n", threadID, err)
	}

	cleanupTestData(engine)
	fmt.Printf("协程 %d: 性能测试完成\n", threadID)
}

func runAdvancedTests(threadID int) {
	fmt.Printf("协程 %d: 开始高级功能测试\n", threadID)

	engine, err := NewRedisQueryEngine(DefaultConfig())
	if err != nil {
		fmt.Printf("协程 %d: 创建引擎失败: %v\n", threadID, err)
		return
	}
	defer engine.Close()

	engine.RegisterModel(&User{})
	engine.RegisterModel(&Product{})
	cleanupTestData(engine)

	dm := NewDataManager(engine, DefaultConfig())

	// 1. 复杂条件查询测试
	fmt.Printf("协程 %d: 1. 复杂条件查询测试\n", threadID)

	// 创建测试数据
	for i := 0; i < 20; i++ {

		user := &User{
			ID:       threadID*1000 + i,
			Name:     fmt.Sprintf("测试用户%d-%d", threadID, i),
			Email:    fmt.Sprintf("test%d_%d@example.com", threadID, i),
			Age:      18 + i,
			CreateAt: time.Now().Unix() - int64(i*3600),
		}
		if i%2 == 0 {
			user.Status = "active"
		} else {
			user.Status = "inactive"
		}
		dm.Create(user)
	}

	// 测试各种查询条件
	queries := []struct {
		name string
		qb   *QueryBuilder
	}{
		{
			name: "范围查询",
			qb:   engine.Query("users").Where("age", ">=", 20).Where("age", "<=", 30),
		},
		{
			name: "IN查询",
			qb:   engine.Query("users").In("status", []interface{}{"active", "inactive"}),
		},
		{
			name: "LIKE查询",
			qb:   engine.Query("users").Like("name", "测试用户"),
		},
		{
			name: "排序分页",
			qb:   engine.Query("users").OrderBy("create_at", true).Limit(5).Offset(2),
		},
		{
			name: "组合查询",
			qb: engine.Query("users").
				Where("age", ">", 20).
				Where("status", "=", "active").
				OrWhere("email", "LIKE", "test%").
				OrderBy("age", false).
				Limit(10),
		},
	}

	for _, query := range queries {
		results, err := query.qb.Find(&User{})
		if err != nil {
			fmt.Printf("协程 %d: %s 失败: %v\n", threadID, query.name, err)
		} else {
			fmt.Printf("协程 %d: %s 成功: 找到 %d 条记录\n", threadID, query.name, len(results))
		}
	}

	// 2. 事务一致性测试
	fmt.Printf("协程 %d: 2. 事务一致性测试\n", threadID)

	// 模拟并发更新
	var consistencyWG sync.WaitGroup
	consistencyErrors := make(chan error, 5)

	for i := 0; i < 5; i++ {
		consistencyWG.Add(1)
		go func(updateID int) {
			defer consistencyWG.Done()
			user := &User{
				ID:     threadID*1000 + 999, // 相同ID
				Name:   fmt.Sprintf("并发用户%d", updateID),
				Email:  fmt.Sprintf("concurrent%d@example.com", updateID),
				Age:    25,
				Status: "active",
			}
			if err := dm.Create(user); err != nil {
				// 预期大部分会失败，只有第一个成功
				if !strings.Contains(err.Error(), "唯一约束冲突") {
					consistencyErrors <- err
				}
			}
		}(i)
	}

	consistencyWG.Wait()
	close(consistencyErrors)

	for err := range consistencyErrors {
		fmt.Printf("协程 %d: 一致性测试错误: %v\n", threadID, err)
	}

	cleanupTestData(engine)
	fmt.Printf("协程 %d: 高级功能测试完成\n", threadID)
}

func main() {
	fmt.Println("Redis ORM 高性能分布式实现 - 生产级测试")
	fmt.Println("=====================================")

	start := time.Now()
	wait := sync.WaitGroup{}

	// 并发运行多个测试协程
	for i := 0; i < 3; i++ {
		wait.Add(1)
		go func(threadID int) {
			defer wait.Done()

			// 运行基础功能测试
			runBasicTests(threadID)

			// 运行索引测试
			runIndexTests(threadID)

			// 运行性能测试
			runPerformanceTests(threadID)

			// 运行高级功能测试
			runAdvancedTests(threadID)

		}(i)
		<-time.After(200 * time.Millisecond)
	}

	wait.Wait()

	duration := time.Since(start)
	fmt.Printf("\n所有测试完成! 总耗时: %v\n", duration)
	fmt.Println("=====================================")
}
