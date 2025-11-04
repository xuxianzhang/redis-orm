/*
* Author : xuxia
* Group  : vGPU
* Date   : 2025/11/4 下午10:44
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

// ============================ 数据结构定义 ============================

// QueryBuilder 查询构建器
type QueryBuilder struct {
	table      string
	conditions []Condition
	orders     []Order
	limit      int
	offset     int
	fields     []string
	engine     *RedisQueryEngine
}

// Condition 查询条件
type Condition struct {
	field    string
	operator string
	value    interface{}
	logic    string // AND / OR
}

// Order 排序
type Order struct {
	field string
	desc  bool
}

// DataModel 数据模型接口
type DataModel interface {
	GetTableName() string
	GetPrimaryKey() string
	ToMap() map[string]interface{}
	FromMap(data map[string]interface{}) error
}

// User 示例用户模型
type User struct {
	ID       int    `redis:"id" json:"id"`
	Name     string `redis:"name" json:"name"`
	Email    string `redis:"email" json:"email"`
	Age      int    `redis:"age" json:"age"`
	Status   string `redis:"status" json:"status"`
	CreateAt int64  `redis:"create_at" json:"create_at"`
}

func (u *User) GetTableName() string {
	return "users"
}

func (u *User) GetPrimaryKey() string {
	return "id"
}

func (u *User) ToMap() map[string]interface{} {
	return map[string]interface{}{
		"id":        u.ID,
		"name":      u.Name,
		"email":     u.Email,
		"age":       u.Age,
		"status":    u.Status,
		"create_at": u.CreateAt,
	}
}

func (u *User) FromMap(data map[string]interface{}) error {
	// 处理不同类型的数据转换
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
	return nil
}

// ============================ Redis 查询引擎 ============================

// RedisQueryEngine Redis 查询引擎
type RedisQueryEngine struct {
	redisClient rueidis.Client
	ctx         context.Context
}

// NewRedisQueryEngine 创建查询引擎
func NewRedisQueryEngine(redisAddr string) (*RedisQueryEngine, error) {
	// 连接 Redis
	redisClient, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{redisAddr},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %v", err)
	}

	// 测试 Redis 连接
	if err := redisClient.Do(context.Background(), redisClient.B().Ping().Build()).Error(); err != nil {
		return nil, fmt.Errorf("Redis ping failed: %v", err)
	}

	return &RedisQueryEngine{
		redisClient: redisClient,
		ctx:         context.Background(),
	}, nil
}

// Close 关闭连接
func (e *RedisQueryEngine) Close() {
	if e.redisClient != nil {
		e.redisClient.Close()
	}
}

// Query 创建查询构建器
func (e *RedisQueryEngine) Query(table string) *QueryBuilder {
	return &QueryBuilder{
		table:  table,
		engine: e,
	}
}

// ============================ 查询构建器方法 ============================

// Where 添加条件
func (qb *QueryBuilder) Where(field, operator string, value interface{}) *QueryBuilder {
	qb.conditions = append(qb.conditions, Condition{
		field:    field,
		operator: operator,
		value:    value,
		logic:    "AND",
	})
	return qb
}

// OrWhere 添加 OR 条件
func (qb *QueryBuilder) OrWhere(field, operator string, value interface{}) *QueryBuilder {
	qb.conditions = append(qb.conditions, Condition{
		field:    field,
		operator: operator,
		value:    value,
		logic:    "OR",
	})
	return qb
}

// In 添加 IN 条件
func (qb *QueryBuilder) In(field string, values []interface{}) *QueryBuilder {
	return qb.Where(field, "IN", values)
}

// NotIn 添加 NOT IN 条件
func (qb *QueryBuilder) NotIn(field string, values []interface{}) *QueryBuilder {
	return qb.Where(field, "NOT IN", values)
}

// Like 添加 LIKE 条件
func (qb *QueryBuilder) Like(field string, value string) *QueryBuilder {
	return qb.Where(field, "LIKE", value)
}

// OrderBy 添加排序
func (qb *QueryBuilder) OrderBy(field string, desc ...bool) *QueryBuilder {
	isDesc := false
	if len(desc) > 0 {
		isDesc = desc[0]
	}
	qb.orders = append(qb.orders, Order{field: field, desc: isDesc})
	return qb
}

// Limit 设置限制
func (qb *QueryBuilder) Limit(limit int) *QueryBuilder {
	qb.limit = limit
	return qb
}

// Offset 设置偏移
func (qb *QueryBuilder) Offset(offset int) *QueryBuilder {
	qb.offset = offset
	return qb
}

// Select 设置查询字段
func (qb *QueryBuilder) Select(fields ...string) *QueryBuilder {
	qb.fields = fields
	return qb
}

// Find 执行查询
func (qb *QueryBuilder) Find(model DataModel) ([]interface{}, error) {
	return qb.engine.find(qb, model)
}

// ============================ 查询执行 ============================

// find 执行查询（简化版，使用 Hash 扫描）
func (e *RedisQueryEngine) find(qb *QueryBuilder, model DataModel) ([]interface{}, error) {
	// 获取所有匹配的键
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

	// 遍历所有键，获取数据并过滤
	for _, key := range keys {
		// 获取 Hash 数据
		cmd := e.redisClient.B().Hgetall().Key(key).Build()
		data, err := e.redisClient.Do(e.ctx, cmd).AsStrMap()
		if err != nil {
			continue
		}

		if len(data) == 0 {
			continue
		}

		// 转换为模型
		newModel := reflect.New(reflect.TypeOf(model).Elem()).Interface().(DataModel)
		if err := newModel.FromMap(convertMap(data)); err != nil {
			continue
		}

		// 应用条件过滤
		if e.matchesConditions(newModel, qb.conditions) {
			results = append(results, newModel)
		}
	}

	// 应用排序
	results = e.applySorting(results, qb.orders)

	// 应用分页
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

// matchesConditions 检查数据是否匹配所有条件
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

// evaluateCondition 评估单个条件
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

// compareNumbers 比较数字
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

// toFloat 转换为浮点数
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

// applySorting 应用排序
func (e *RedisQueryEngine) applySorting(results []interface{}, orders []Order) []interface{} {
	if len(orders) == 0 {
		return results
	}

	// 简化排序实现
	for i := len(orders) - 1; i >= 0; i-- {
		order := orders[i]
		e.sortByField(results, order.field, order.desc)
	}

	return results
}

// sortByField 按字段排序
func (e *RedisQueryEngine) sortByField(results []interface{}, field string, desc bool) {
	// 使用冒泡排序简化实现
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

// ============================ 数据管理 ============================

// DataManager 数据管理器
type DataManager struct {
	engine *RedisQueryEngine
	mutex  sync.RWMutex
}

// NewDataManager 创建数据管理器
func NewDataManager(engine *RedisQueryEngine) *DataManager {
	return &DataManager{
		engine: engine,
	}
}

// Create 创建数据
func (dm *DataManager) Create(model DataModel) error {
	dm.mutex.Lock()
	defer dm.mutex.Unlock()

	// 写入 Redis
	if err := dm.saveToRedis(model); err != nil {
		return err
	}

	return nil
}

// Update 更新数据
func (dm *DataManager) Update(model DataModel) error {
	dm.mutex.Lock()
	defer dm.mutex.Unlock()

	// 更新 Redis
	if err := dm.saveToRedis(model); err != nil {
		return err
	}

	return nil
}

// Delete 删除数据
func (dm *DataManager) Delete(model DataModel) error {
	dm.mutex.Lock()
	defer dm.mutex.Unlock()

	data := model.ToMap()
	key := fmt.Sprintf("%s:%v", model.GetTableName(), data[model.GetPrimaryKey()])
	cmd := dm.engine.redisClient.B().Del().Key(key).Build()
	_, err := dm.engine.redisClient.Do(dm.engine.ctx, cmd).ToInt64()
	return err
}

// FindByID 根据ID查找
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

// saveToRedis 保存到 Redis
func (dm *DataManager) saveToRedis(model DataModel) error {
	data := model.ToMap()
	key := fmt.Sprintf("%s:%v", model.GetTableName(), data[model.GetPrimaryKey()])

	// 使用 HSet 命令，逐个添加字段和值
	cmd := dm.engine.redisClient.B().Hset().Key(key).FieldValue()

	for field, value := range data {
		cmd = cmd.FieldValue(field, fmt.Sprintf("%v", value))
	}

	builtCmd := cmd.Build()
	_, err := dm.engine.redisClient.Do(dm.engine.ctx, builtCmd).ToInt64()
	return err
}

// ============================ 工具函数 ============================

func convertMap(redisMap map[string]string) map[string]interface{} {
	result := make(map[string]interface{})
	for k, v := range redisMap {
		// 尝试转换为适当的数据类型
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

// cleanupTestData 清理测试数据
func cleanupTestData(engine *RedisQueryEngine) {
	cmd := engine.redisClient.B().Keys().Pattern("users:*").Build()
	keysResult, err := engine.redisClient.Do(context.Background(), cmd).ToArray()
	if err != nil {
		return
	}

	for _, key := range keysResult {
		if keyStr, err := key.ToString(); err == nil {
			engine.redisClient.Do(context.Background(), engine.redisClient.B().Del().Key(keyStr).Build())
		}
	}
}

// ============================ 简单测试函数 ============================

func runTests() {
	fmt.Println("开始运行测试...")

	// 初始化查询引擎
	engine, err := NewRedisQueryEngine("localhost:6379")
	if err != nil {
		fmt.Printf("Redis 不可用，跳过测试: %v\n", err)
		return
	}
	defer engine.Close()

	// 清理测试数据
	cleanupTestData(engine)

	dm := NewDataManager(engine)

	// 测试数据
	users := []*User{
		{ID: 1, Name: "张三", Email: "zhangsan@example.com", Age: 25, Status: "active", CreateAt: time.Now().Unix()},
		{ID: 2, Name: "李四", Email: "lisi@example.com", Age: 30, Status: "inactive", CreateAt: time.Now().Unix()},
		{ID: 3, Name: "王五", Email: "wangwu@example.com", Age: 28, Status: "active", CreateAt: time.Now().Unix()},
		{ID: 4, Name: "赵六", Email: "zhaoliu@example.com", Age: 35, Status: "active", CreateAt: time.Now().Unix()},
	}

	// 测试创建数据
	fmt.Println("1. 测试创建数据...")
	for _, user := range users {
		if err := dm.Create(user); err != nil {
			fmt.Printf("  创建失败: %v\n", err)
		} else {
			fmt.Printf("  创建成功: %s\n", user.Name)
		}
	}

	// 等待数据写入
	time.Sleep(100 * time.Millisecond)

	// 测试查询所有数据
	fmt.Println("2. 测试查询所有数据...")
	results, err := engine.Query("users").Find(&User{})
	if err != nil {
		fmt.Printf("  查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个用户\n", len(results))
	}

	// 测试条件查询
	fmt.Println("3. 测试条件查询 (age > 25)...")
	results, err = engine.Query("users").
		Where("age", ">", 25).
		Find(&User{})
	if err != nil {
		fmt.Printf("  条件查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个年龄大于25的用户\n", len(results))
	}

	// 测试 AND 条件
	fmt.Println("4. 测试 AND 条件 (age > 25 AND status=active)...")
	results, err = engine.Query("users").
		Where("age", ">", 25).
		Where("status", "=", "active").
		Find(&User{})
	if err != nil {
		fmt.Printf("  AND条件查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个活跃且年龄大于25的用户\n", len(results))
	}

	// 测试 OR 条件
	fmt.Println("5. 测试 OR 条件 (age < 26 OR status=inactive)...")
	results, err = engine.Query("users").
		Where("age", "<", 26).
		OrWhere("status", "=", "inactive").
		Find(&User{})
	if err != nil {
		fmt.Printf("  OR条件查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个年龄小于26或状态为inactive的用户\n", len(results))
	}

	// 测试 LIKE 查询
	fmt.Println("6. 测试 LIKE 查询 (name LIKE '张')...")
	results, err = engine.Query("users").
		Like("name", "张").
		Find(&User{})
	if err != nil {
		fmt.Printf("  LIKE查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个名字包含'张'的用户\n", len(results))
	}

	// 测试 IN 查询
	fmt.Println("7. 测试 IN 查询 (age IN [25,30])...")
	results, err = engine.Query("users").
		In("age", []interface{}{25, 30}).
		Find(&User{})
	if err != nil {
		fmt.Printf("  IN查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个年龄在[25,30]的用户\n", len(results))
	}

	// 测试排序
	fmt.Println("8. 测试排序 (age DESC)...")
	results, err = engine.Query("users").
		OrderBy("age", true).
		Find(&User{})
	if err != nil {
		fmt.Printf("  排序查询失败: %v\n", err)
	} else if len(results) > 1 {
		user1 := results[0].(*User)
		user2 := results[1].(*User)
		fmt.Printf("  排序结果: 第一个用户年龄=%d, 第二个用户年龄=%d\n", user1.Age, user2.Age)
	}

	// 测试分页
	fmt.Println("9. 测试分页 (LIMIT 2 OFFSET 1)...")
	results, err = engine.Query("users").
		OrderBy("id", false).
		Limit(2).
		Offset(1).
		Find(&User{})
	if err != nil {
		fmt.Printf("  分页查询失败: %v\n", err)
	} else {
		fmt.Printf("  分页结果: 找到 %d 个用户\n", len(results))
	}

	// 测试更新数据
	fmt.Println("10. 测试更新数据...")
	user := &User{ID: 1}
	if err := dm.FindByID("users", 1, user); err != nil {
		fmt.Printf("  查找用户失败: %v\n", err)
	} else {
		user.Age = 26
		if err := dm.Update(user); err != nil {
			fmt.Printf("  更新失败: %v\n", err)
		} else {
			fmt.Printf("  更新成功: 用户年龄改为26\n")
		}
	}

	// 测试删除数据
	fmt.Println("11. 测试删除数据...")
	deleteUser := &User{ID: 4}
	if err := dm.Delete(deleteUser); err != nil {
		fmt.Printf("  删除失败: %v\n", err)
	} else {
		fmt.Printf("  删除成功: 用户ID=4\n")
	}

	// 测试并发操作
	fmt.Println("12. 测试并发操作...")
	cleanupTestData(engine) // 清理之前的测试数据

	var wg sync.WaitGroup
	errors := make(chan error, 10)

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			user := &User{
				ID:       100 + id,
				Name:     fmt.Sprintf("ConcurrentUser%d", id),
				Email:    fmt.Sprintf("user%d@example.com", id),
				Age:      20 + id,
				Status:   "active",
				CreateAt: time.Now().Unix(),
			}
			if err := dm.Create(user); err != nil {
				errors <- err
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	errorCount := 0
	for err := range errors {
		errorCount++
		fmt.Printf("  并发操作错误: %v\n", err)
	}

	if errorCount == 0 {
		fmt.Println("  所有并发操作成功完成")
	}

	// 验证并发创建的数据
	results, err = engine.Query("users").
		Like("name", "ConcurrentUser").
		Find(&User{})
	if err != nil {
		fmt.Printf("  并发查询失败: %v\n", err)
	} else {
		fmt.Printf("  找到 %d 个并发创建的用户\n", len(results))
	}

	// 最后清理所有测试数据
	cleanupTestData(engine)

	fmt.Println("所有测试完成!")
}

// ============================ 主函数 ============================

func main() {
	// 初始化查询引擎
	engine, err := NewRedisQueryEngine("localhost:6379")
	if err != nil {
		log.Fatalf("Failed to initialize query engine: %v", err)
	}
	defer engine.Close()

	// 清理测试数据
	defer cleanupTestData(engine)

	dm := NewDataManager(engine)

	// 创建示例用户
	user := &User{
		ID:       1,
		Name:     "测试用户",
		Email:    "test@example.com",
		Age:      25,
		Status:   "active",
		CreateAt: time.Now().Unix(),
	}

	// 创建数据
	if err := dm.Create(user); err != nil {
		log.Fatalf("Failed to create user: %v", err)
	}
	log.Println("User created successfully")

	// 查询数据
	results, err := engine.Query("users").
		Where("age", ">", 20).
		Where("status", "=", "active").
		OrderBy("create_at", true).
		Limit(10).
		Find(&User{})

	if err != nil {
		log.Fatalf("Query failed: %v", err)
	}

	log.Printf("Found %d users:", len(results))
	for i, result := range results {
		if user, ok := result.(*User); ok {
			log.Printf("%d: ID=%d, Name=%s, Email=%s, Age=%d", i+1, user.ID, user.Name, user.Email, user.Age)
		}
	}

	// 运行测试
	fmt.Println("\n开始运行完整测试套件...")
	runTests()
}
