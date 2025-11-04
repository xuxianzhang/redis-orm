/*
* Author : xuxia
* Group  : vGPU
* Date   : 2025/11/5 上午1:50
 */
package main

import (
	"context"
	"encoding/json"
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
	BatchSizeLimit        = 1000
)

type IndexType string

const (
	IndexTypePrimary IndexType = "PRIMARY"
	IndexTypeUnique  IndexType = "UNIQUE"
	IndexTypeNormal  IndexType = "NORMAL"
)

type Config struct {
	RedisAddr      string
	LockTimeout    time.Duration
	LockRetryDelay time.Duration
	MaxRetries     int
	BatchSizeLimit int
}

func DefaultConfig() *Config {
	return &Config{
		RedisAddr:      "localhost:6379",
		LockTimeout:    DefaultLockTimeout,
		LockRetryDelay: DefaultLockRetryDelay,
		MaxRetries:     DefaultMaxRetries,
		BatchSizeLimit: BatchSizeLimit,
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

// Product 产品模型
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

// ============================ Lua脚本管理器 ============================

type LuaScriptManager struct {
	client  rueidis.Client
	ctx     context.Context
	scripts map[string]string
	shaMap  map[string]string
	mutex   sync.RWMutex
}

func NewLuaScriptManager(client rueidis.Client) *LuaScriptManager {
	return &LuaScriptManager{
		client:  client,
		ctx:     context.Background(),
		scripts: make(map[string]string),
		shaMap:  make(map[string]string),
	}
}

// RegisterScript 注册Lua脚本
func (lm *LuaScriptManager) RegisterScript(name, script string) error {
	lm.mutex.Lock()
	defer lm.mutex.Unlock()

	lm.scripts[name] = script

	// 加载脚本到Redis并获取SHA
	cmd := lm.client.B().ScriptLoad().Script(script).Build()
	sha, err := lm.client.Do(lm.ctx, cmd).ToString()
	if err != nil {
		return fmt.Errorf("加载脚本 %s 失败: %v", name, err)
	}

	lm.shaMap[name] = sha
	log.Printf("注册Lua脚本: %s, SHA: %s", name, sha)
	return nil
}

// ExecuteScript 执行Lua脚本
func (lm *LuaScriptManager) ExecuteScript(name string, keys []string, args []string) (interface{}, error) {
	lm.mutex.RLock()
	sha, exists := lm.shaMap[name]
	lm.mutex.RUnlock()

	if !exists {
		return nil, fmt.Errorf("脚本 %s 未注册", name)
	}

	// 使用EVALSHA执行
	cmd := lm.client.B().Evalsha().Sha1(sha).Numkeys(int64(len(keys))).Key(keys...).Arg(args...).Build()
	result, err := lm.client.Do(lm.ctx, cmd).ToAny()
	if err != nil {
		// 如果脚本不存在，重新加载
		if strings.Contains(err.Error(), "NOSCRIPT") {
			return lm.executeScriptDirect(name, keys, args)
		}
		return nil, err
	}

	return result, nil
}

// executeScriptDirect 直接执行脚本
func (lm *LuaScriptManager) executeScriptDirect(name string, keys []string, args []string) (interface{}, error) {
	lm.mutex.RLock()
	script, exists := lm.scripts[name]
	lm.mutex.RUnlock()

	if !exists {
		return nil, fmt.Errorf("脚本 %s 未注册", name)
	}

	cmd := lm.client.B().Eval().Script(script).Numkeys(int64(len(keys))).Key(keys...).Arg(args...).Build()
	return lm.client.Do(lm.ctx, cmd).ToAny()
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

	if _, loaded := im.tableIndexes.LoadOrStore(table, true); loaded {
		return nil
	}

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

// ============================ 数据管理器（Lua优化版） ============================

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

// BatchCreateWithLua 使用Lua脚本批量创建 - 原子性操作
func (dm *DataManager) BatchCreateWithLua(models []DataModel) error {
	if len(models) == 0 {
		return nil
	}
	if len(models) > dm.config.BatchSizeLimit {
		return fmt.Errorf("批量操作超出限制: %d > %d", len(models), dm.config.BatchSizeLimit)
	}

	table := models[0].GetTableName()
	indexes := dm.engine.indexManager.GetTableIndexes(table)

	// 准备批量创建数据
	records := make([]map[string]interface{}, len(models))
	for i, model := range models {
		data := model.ToMap()

		// 设置时间戳
		now := time.Now().Unix()
		if data["create_at"] == nil {
			data["create_at"] = now
		}
		data["update_at"] = now
		model.FromMap(data)

		records[i] = data
	}

	// 序列化数据
	recordsJSON, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("序列化记录失败: %v", err)
	}

	// 序列化索引信息
	indexesInfo := make([]map[string]interface{}, 0)
	for _, index := range indexes {
		indexInfo := map[string]interface{}{
			"name":   index.Name,
			"type":   string(index.Type),
			"fields": index.Fields,
			"unique": index.Unique,
		}
		indexesInfo = append(indexesInfo, indexInfo)
	}
	indexesJSON, err := json.Marshal(indexesInfo)
	if err != nil {
		return fmt.Errorf("序列化索引失败: %v", err)
	}

	// 使用Lua脚本执行批量创建
	keys := []string{fmt.Sprintf("%s:batch_lock", table)}
	args := []string{
		table,
		string(recordsJSON),
		string(indexesJSON),
	}

	result, err := dm.engine.scriptManager.ExecuteScript("batch_create", keys, args)
	if err != nil {
		return fmt.Errorf("批量创建执行失败: %v", err)
	}

	if resultStr, ok := result.(string); ok && resultStr != "OK" {
		return fmt.Errorf("批量创建失败: %s", resultStr)
	}

	return nil
}

// BatchUpdateWithLua 使用Lua脚本批量更新
func (dm *DataManager) BatchUpdateWithLua(models []DataModel) error {
	if len(models) == 0 {
		return nil
	}
	if len(models) > dm.config.BatchSizeLimit {
		return fmt.Errorf("批量操作超出限制: %d > %d", len(models), dm.config.BatchSizeLimit)
	}

	table := models[0].GetTableName()
	indexes := dm.engine.indexManager.GetTableIndexes(table)

	// 准备批量更新数据
	records := make([]map[string]interface{}, len(models))
	for i, model := range models {
		data := model.ToMap()

		// 设置更新时间戳
		data["update_at"] = time.Now().Unix()
		model.FromMap(data)

		records[i] = data
	}

	// 序列化数据
	recordsJSON, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("序列化记录失败: %v", err)
	}

	// 序列化索引信息
	indexesInfo := make([]map[string]interface{}, 0)
	for _, index := range indexes {
		indexInfo := map[string]interface{}{
			"name":   index.Name,
			"type":   string(index.Type),
			"fields": index.Fields,
			"unique": index.Unique,
		}
		indexesInfo = append(indexesInfo, indexInfo)
	}
	indexesJSON, err := json.Marshal(indexesInfo)
	if err != nil {
		return fmt.Errorf("序列化索引失败: %v", err)
	}

	// 使用Lua脚本执行批量更新
	keys := []string{fmt.Sprintf("%s:batch_lock", table)}
	args := []string{
		table,
		string(recordsJSON),
		string(indexesJSON),
	}

	result, err := dm.engine.scriptManager.ExecuteScript("batch_update", keys, args)
	if err != nil {
		return fmt.Errorf("批量更新执行失败: %v", err)
	}

	if resultStr, ok := result.(string); ok && resultStr != "OK" {
		return fmt.Errorf("批量更新失败: %s", resultStr)
	}

	return nil
}

// BatchDeleteWithLua 使用Lua脚本批量删除
func (dm *DataManager) BatchDeleteWithLua(models []DataModel) error {
	if len(models) == 0 {
		return nil
	}
	if len(models) > dm.config.BatchSizeLimit {
		return fmt.Errorf("批量操作超出限制: %d > %d", len(models), dm.config.BatchSizeLimit)
	}

	table := models[0].GetTableName()
	indexes := dm.engine.indexManager.GetTableIndexes(table)

	// 准备批量删除数据
	records := make([]map[string]interface{}, len(models))
	for i, model := range models {
		data := model.ToMap()
		records[i] = data
	}

	// 序列化数据
	recordsJSON, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("序列化记录失败: %v", err)
	}

	// 序列化索引信息
	indexesInfo := make([]map[string]interface{}, 0)
	for _, index := range indexes {
		indexInfo := map[string]interface{}{
			"name":   index.Name,
			"type":   string(index.Type),
			"fields": index.Fields,
			"unique": index.Unique,
		}
		indexesInfo = append(indexesInfo, indexInfo)
	}
	indexesJSON, err := json.Marshal(indexesInfo)
	if err != nil {
		return fmt.Errorf("序列化索引失败: %v", err)
	}

	// 使用Lua脚本执行批量删除
	keys := []string{fmt.Sprintf("%s:batch_lock", table)}
	args := []string{
		table,
		string(recordsJSON),
		string(indexesJSON),
	}

	result, err := dm.engine.scriptManager.ExecuteScript("batch_delete", keys, args)
	if err != nil {
		return fmt.Errorf("批量删除执行失败: %v", err)
	}

	if resultStr, ok := result.(string); ok && resultStr != "OK" {
		return fmt.Errorf("批量删除失败: %s", resultStr)
	}

	return nil
}

// 单记录操作（保持原有实现）
func (dm *DataManager) Create(model DataModel) error {
	return dm.createWithRetry(model, 0)
}

func (dm *DataManager) createWithRetry(model DataModel, retryCount int) error {
	data := model.ToMap()
	table := model.GetTableName()
	primaryKey := model.GetPrimaryKey()

	now := time.Now().Unix()
	if data["create_at"] == nil {
		data["create_at"] = now
	}
	data["update_at"] = now
	model.FromMap(data)

	lockKey := fmt.Sprintf("%s:create:%v", table, data[primaryKey])
	lock := dm.engine.NewDistributedLock(lockKey)

	if err := lock.Acquire(); err != nil {
		return fmt.Errorf("获取锁失败: %v", err)
	}
	defer lock.Release()

	// 使用Lua脚本执行单记录创建
	recordJSON, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("序列化记录失败: %v", err)
	}

	indexes := dm.engine.indexManager.GetTableIndexes(table)
	indexesInfo := make([]map[string]interface{}, 0)
	for _, index := range indexes {
		indexInfo := map[string]interface{}{
			"name":   index.Name,
			"type":   string(index.Type),
			"fields": index.Fields,
			"unique": index.Unique,
		}
		indexesInfo = append(indexesInfo, indexInfo)
	}
	indexesJSON, err := json.Marshal(indexesInfo)
	if err != nil {
		return fmt.Errorf("序列化索引失败: %v", err)
	}

	keys := []string{lockKey}
	args := []string{
		table,
		string(recordJSON),
		string(indexesJSON),
		fmt.Sprintf("%v", data[primaryKey]),
	}

	result, err := dm.engine.scriptManager.ExecuteScript("single_create", keys, args)
	if err != nil {
		if retryCount < dm.config.MaxRetries {
			time.Sleep(time.Duration(retryCount+1) * dm.config.LockRetryDelay)
			return dm.createWithRetry(model, retryCount+1)
		}
		return fmt.Errorf("创建执行失败: %v", err)
	}

	if resultStr, ok := result.(string); ok && resultStr != "OK" {
		return fmt.Errorf("创建失败: %s", resultStr)
	}

	return nil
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

// ============================ Redis查询引擎 ============================

type RedisQueryEngine struct {
	redisClient   rueidis.Client
	scriptManager *LuaScriptManager
	indexManager  *IndexManager
	dataManager   *DataManager
	config        *Config
	ctx           context.Context
	cancel        context.CancelFunc
}

func NewRedisQueryEngine(config *Config) (*RedisQueryEngine, error) {
	if config == nil {
		config = DefaultConfig()
	}

	redisClient, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{config.RedisAddr},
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

	// 初始化组件
	engine.scriptManager = NewLuaScriptManager(redisClient)
	engine.indexManager = NewIndexManager(engine, config)
	engine.dataManager = NewDataManager(engine, config)

	// 注册Lua脚本
	if err := engine.registerLuaScripts(); err != nil {
		return nil, fmt.Errorf("注册Lua脚本失败: %v", err)
	}

	return engine, nil
}

// registerLuaScripts 注册所有Lua脚本
func (e *RedisQueryEngine) registerLuaScripts() error {
	scripts := map[string]string{
		"batch_create": `
local table_name = ARGV[1]
local records_json = ARGV[2]
local indexes_json = ARGV[3]

-- 解析数据
local records = cjson.decode(records_json)
local indexes = cjson.decode(indexes_json)

-- 检查唯一约束
for _, index in ipairs(indexes) do
    if index.unique then
        for _, record in ipairs(records) do
            local index_key_parts = {}
            for _, field in ipairs(index.fields) do
                table.insert(index_key_parts, tostring(record[field] or ""))
            end
            local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
            
            -- 检查索引是否已存在
            local existing_id = redis.call("GET", index_key)
            if existing_id then
                return "UNIQUE_CONSTRAINT_VIOLATION: " .. index.name .. " already exists"
            end
        end
    end
end

-- 插入数据和创建索引
for _, record in ipairs(records) do
    local record_key = table_name .. ":" .. tostring(record.id)
    
    -- 插入数据
    local fields = {}
    for k, v in pairs(record) do
        table.insert(fields, k)
        table.insert(fields, tostring(v))
    end
    redis.call("HSET", record_key, unpack(fields))
    
    -- 创建索引
    for _, index in ipairs(indexes) do
        local index_key_parts = {}
        for _, field in ipairs(index.fields) do
            table.insert(index_key_parts, tostring(record[field] or ""))
        end
        local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
        redis.call("SET", index_key, tostring(record.id))
    end
end

return "OK"
`,

		"batch_update": `
local table_name = ARGV[1]
local records_json = ARGV[2]
local indexes_json = ARGV[3]

local records = cjson.decode(records_json)
local indexes = cjson.decode(indexes_json)

-- 获取旧数据并检查约束
local old_records = {}
for _, record in ipairs(records) do
    local record_key = table_name .. ":" .. tostring(record.id)
    local old_data = redis.call("HGETALL", record_key)
    if #old_data == 0 then
        return "RECORD_NOT_FOUND: " .. record_key
    end
    
    -- 转换旧数据为table
    local old_record = {}
    for i = 1, #old_data, 2 do
        old_record[old_data[i]] = old_data[i+1]
    end
    table.insert(old_records, old_record)
    
    -- 检查唯一约束（排除当前记录）
    for _, index in ipairs(indexes) do
        if index.unique then
            local new_index_key_parts = {}
            local old_index_key_parts = {}
            
            for _, field in ipairs(index.fields) do
                table.insert(new_index_key_parts, tostring(record[field] or ""))
                table.insert(old_index_key_parts, tostring(old_record[field] or ""))
            end
            
            local new_index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(new_index_key_parts, ":")
            local old_index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(old_index_key_parts, ":")
            
            -- 如果索引键发生变化，检查新键是否已存在
            if new_index_key ~= old_index_key then
                local existing_id = redis.call("GET", new_index_key)
                if existing_id and existing_id ~= tostring(record.id) then
                    return "UNIQUE_CONSTRAINT_VIOLATION: " .. index.name .. " already exists"
                end
            end
        end
    end
end

-- 删除旧索引
for i, old_record in ipairs(old_records) do
    for _, index in ipairs(indexes) do
        local index_key_parts = {}
        for _, field in ipairs(index.fields) do
            table.insert(index_key_parts, tostring(old_record[field] or ""))
        end
        local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
        redis.call("DEL", index_key)
    end
end

-- 更新数据和创建新索引
for i, record in ipairs(records) do
    local record_key = table_name .. ":" .. tostring(record.id)
    
    -- 更新数据
    local fields = {}
    for k, v in pairs(record) do
        table.insert(fields, k)
        table.insert(fields, tostring(v))
    end
    redis.call("HSET", record_key, unpack(fields))
    
    -- 创建新索引
    for _, index in ipairs(indexes) do
        local index_key_parts = {}
        for _, field in ipairs(index.fields) do
            table.insert(index_key_parts, tostring(record[field] or ""))
        end
        local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
        redis.call("SET", index_key, tostring(record.id))
    end
end

return "OK"
`,

		"batch_delete": `
local table_name = ARGV[1]
local records_json = ARGV[2]
local indexes_json = ARGV[3]

local records = cjson.decode(records_json)
local indexes = cjson.decode(indexes_json)

-- 删除索引和数据
for _, record in ipairs(records) do
    -- 删除索引
    for _, index in ipairs(indexes) do
        local index_key_parts = {}
        for _, field in ipairs(index.fields) do
            table.insert(index_key_parts, tostring(record[field] or ""))
        end
        local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
        redis.call("DEL", index_key)
    end
    
    -- 删除数据
    local record_key = table_name .. ":" .. tostring(record.id)
    redis.call("DEL", record_key)
end

return "OK"
`,

		"single_create": `
local table_name = ARGV[1]
local record_json = ARGV[2]
local indexes_json = ARGV[3]
local record_id = ARGV[4]

local record = cjson.decode(record_json)
local indexes = cjson.decode(indexes_json)

-- 检查唯一约束
for _, index in ipairs(indexes) do
    if index.unique then
        local index_key_parts = {}
        for _, field in ipairs(index.fields) do
            table.insert(index_key_parts, tostring(record[field] or ""))
        end
        local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
        
        local existing_id = redis.call("GET", index_key)
        if existing_id then
            return "UNIQUE_CONSTRAINT_VIOLATION: " .. index.name .. " already exists"
        end
    end
end

-- 插入数据
local record_key = table_name .. ":" .. record_id
local fields = {}
for k, v in pairs(record) do
    table.insert(fields, k)
    table.insert(fields, tostring(v))
end
redis.call("HSET", record_key, unpack(fields))

-- 创建索引
for _, index in ipairs(indexes) do
    local index_key_parts = {}
    for _, field in ipairs(index.fields) do
        table.insert(index_key_parts, tostring(record[field] or ""))
    end
    local index_key = "idx:" .. table_name .. ":" .. index.name .. ":" .. table.concat(index_key_parts, ":")
    redis.call("SET", index_key, record_id)
end

return "OK"
`,
	}

	for name, script := range scripts {
		if err := e.scriptManager.RegisterScript(name, script); err != nil {
			return fmt.Errorf("注册脚本 %s 失败: %v", name, err)
		}
	}

	return nil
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

func main() {
	fmt.Println("🔥 Redis ORM Lua优化批量操作 - 生产级测试")
	fmt.Println("========================================")

	// 运行生产级测试
	wait := &sync.WaitGroup{}
	for index := 0; index < 100; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			runProductionBatchTests()
		}()
		<-time.After(5 * time.Millisecond)
	}
	wait.Wait()

	fmt.Println("\n✨ 所有测试完成!")
}
