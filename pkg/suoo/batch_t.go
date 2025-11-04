/*
* Author : xuxia
* Group  : vGPU
* Date   : 2025/11/5 上午2:11
 */
package main

import (
	"fmt"
	"sync"
	"time"
)

func runProductionBatchTests() {
	fmt.Println("\n🚀 开始生产级批量操作测试")
	fmt.Println("================================")

	engine, err := NewRedisQueryEngine(DefaultConfig())
	if err != nil {
		fmt.Printf("❌ 创建引擎失败: %v\n", err)
		return
	}
	defer engine.Close()

	// 注册多个模型
	engine.RegisterModel(&User{})
	engine.RegisterModel(&Product{})
	cleanupTestData(engine)

	dm := NewDataManager(engine, DefaultConfig())

	// 测试1: 大规模批量创建性能测试
	fmt.Println("\n1. 📊 大规模批量创建性能测试")
	start := time.Now()

	batchSizes := []int{10, 50, 100, 500}
	for _, size := range batchSizes {
		users := make([]DataModel, size)
		for i := 0; i < size; i++ {
			users[i] = &User{
				ID:     i + 1,
				Name:   fmt.Sprintf("性能测试用户%d", i+1),
				Email:  fmt.Sprintf("perf%d@example.com", i+1),
				Age:    20 + i%30,
				Status: "active",
			}
		}

		batchStart := time.Now()
		if err := dm.BatchCreateWithLua(users); err != nil {
			fmt.Printf("❌ 批量创建 %d 条记录失败: %v\n", size, err)
		} else {
			duration := time.Since(batchStart)
			fmt.Printf("✅ 批量创建 %d 条记录成功, 耗时: %v, 平均: %v/条\n",
				size, duration, duration/time.Duration(size))
		}
		cleanupTestData(engine)
	}

	// 测试2: 批量操作原子性测试
	fmt.Println("\n2. 🔒 批量操作原子性测试")

	// 创建包含重复数据的批量操作
	atomicUsers := make([]DataModel, 5)
	atomicUsers[0] = &User{ID: 1, Name: "用户1", Email: "user1@example.com", Age: 25}
	atomicUsers[1] = &User{ID: 2, Name: "用户2", Email: "user2@example.com", Age: 30}
	atomicUsers[2] = &User{ID: 3, Name: "用户3", Email: "user1@example.com", Age: 35} // 重复邮箱
	atomicUsers[3] = &User{ID: 4, Name: "用户4", Email: "user4@example.com", Age: 40}
	atomicUsers[4] = &User{ID: 5, Name: "用户5", Email: "user5@example.com", Age: 45}

	if err := dm.BatchCreateWithLua(atomicUsers); err != nil {
		fmt.Printf("✅ 原子性测试通过: 批量创建因唯一约束失败(预期)\n")
		fmt.Printf("   错误信息: %v\n", err)

		// 验证没有部分数据被创建
		count := 0
		for i := 1; i <= 5; i++ {
			user := &User{}
			if err := dm.FindByID("users", i, user); err == nil {
				count++
			}
		}
		fmt.Printf("   验证结果: 创建了 %d/5 条记录 (应为0)\n", count)
	} else {
		fmt.Printf("❌ 原子性测试失败: 批量创建应该失败但没有失败\n")
	}

	cleanupTestData(engine)

	// 测试3: 并发批量操作测试
	fmt.Println("\n3. ⚡ 并发批量操作测试")

	var wg sync.WaitGroup
	successCount := 0
	failureCount := 0
	mutex := &sync.Mutex{}

	concurrentBatches := 10
	recordsPerBatch := 20

	for i := 0; i < concurrentBatches; i++ {
		wg.Add(1)
		go func(batchID int) {
			defer wg.Done()

			users := make([]DataModel, recordsPerBatch)
			for j := 0; j < recordsPerBatch; j++ {
				users[j] = &User{
					ID:    batchID*1000 + j + 1,
					Name:  fmt.Sprintf("并发用户%d-%d", batchID, j+1),
					Email: fmt.Sprintf("concurrent%d_%d@example.com", batchID, j+1),
					Age:   20 + j,
				}
			}

			if err := dm.BatchCreateWithLua(users); err != nil {
				mutex.Lock()
				failureCount++
				mutex.Unlock()
				fmt.Printf("   批次 %d: ❌ 失败 - %v\n", batchID, err)
			} else {
				mutex.Lock()
				successCount++
				mutex.Unlock()
				fmt.Printf("   批次 %d: ✅ 成功创建 %d 条记录\n", batchID, recordsPerBatch)
			}
		}(i)
	}

	wg.Wait()
	fmt.Printf("并发测试结果: 成功 %d/%d 批次, 失败 %d/%d 批次\n",
		successCount, concurrentBatches, failureCount, concurrentBatches)

	// 验证总记录数
	results, _ := engine.Query("users").Find(&User{})
	fmt.Printf("最终用户总数: %d (应为: %d)\n", len(results), successCount*recordsPerBatch)

	cleanupTestData(engine)

	// 测试4: 混合批量操作测试
	fmt.Println("\n4. 🔄 混合批量操作测试")

	// 批量创建
	createUsers := make([]DataModel, 30)
	for i := 0; i < 30; i++ {
		createUsers[i] = &User{
			ID:    i + 1,
			Name:  fmt.Sprintf("混合用户%d", i+1),
			Email: fmt.Sprintf("mixed%d@example.com", i+1),
			Age:   20 + i,
		}
	}

	if err := dm.BatchCreateWithLua(createUsers); err != nil {
		fmt.Printf("❌ 混合测试-创建失败: %v\n", err)
	} else {
		fmt.Printf("✅ 混合测试-创建成功: 30条记录\n")
	}

	// 批量更新前10条
	updateUsers := make([]DataModel, 10)
	for i := 0; i < 10; i++ {
		updateUsers[i] = &User{
			ID:    i + 1,
			Name:  fmt.Sprintf("更新用户%d", i+1),
			Email: fmt.Sprintf("updated%d@example.com", i+1),
			Age:   35,
		}
	}

	if err := dm.BatchUpdateWithLua(updateUsers); err != nil {
		fmt.Printf("❌ 混合测试-更新失败: %v\n", err)
	} else {
		fmt.Printf("✅ 混合测试-更新成功: 10条记录\n")
	}

	// 批量删除中间10条
	deleteUsers := make([]DataModel, 10)
	for i := 0; i < 10; i++ {
		deleteUsers[i] = &User{ID: i + 11}
	}

	if err := dm.BatchDeleteWithLua(deleteUsers); err != nil {
		fmt.Printf("❌ 混合测试-删除失败: %v\n", err)
	} else {
		fmt.Printf("✅ 混合测试-删除成功: 10条记录\n")
	}

	// 验证最终状态
	finalResults, _ := engine.Query("users").Find(&User{})
	fmt.Printf("混合操作后用户总数: %d (应为: 20)\n", len(finalResults))

	cleanupTestData(engine)

	// 测试5: 产品模型批量操作测试
	fmt.Println("\n5. 📦 产品模型批量操作测试")

	products := make([]DataModel, 50)
	for i := 0; i < 50; i++ {
		products[i] = &Product{
			ID:          i + 1,
			Name:        fmt.Sprintf("产品%d", i+1),
			Price:       9.99 + float64(i),
			Stock:       100 - i,
			Category:    fmt.Sprintf("类别%d", (i%5)+1),
			IsAvailable: i%3 != 0,
		}
	}

	start = time.Now()
	if err := dm.BatchCreateWithLua(products); err != nil {
		fmt.Printf("❌ 产品批量创建失败: %v\n", err)
	} else {
		duration := time.Since(start)
		fmt.Printf("✅ 产品批量创建成功: 50条记录, 耗时: %v\n", duration)

		// 验证产品数据
		product := &Product{}
		if err := dm.FindByID("products", 1, product); err != nil {
			fmt.Printf("❌ 产品数据验证失败: %v\n", err)
		} else {
			fmt.Printf("✅ 产品数据验证成功: %s, 价格: %.2f, 库存: %d\n",
				product.Name, product.Price, product.Stock)
		}
	}

	cleanupTestData(engine)

	// 测试6: 网络异常模拟测试
	fmt.Println("\n6. 🌐 网络异常模拟测试")

	// 创建大量数据测试网络传输
	largeBatch := make([]DataModel, 200)
	for i := 0; i < 200; i++ {
		largeBatch[i] = &User{
			ID:     i + 1,
			Name:   fmt.Sprintf("大数据用户%d这是一个比较长的用户名用于测试大数据传输", i+1),
			Email:  fmt.Sprintf("large_data_user_%d_with_very_long_email_address@example.com", i+1),
			Age:    20 + i%40,
			Status: "active",
		}
	}

	start = time.Now()
	if err := dm.BatchCreateWithLua(largeBatch); err != nil {
		fmt.Printf("❌ 大数据批量创建失败: %v\n", err)
	} else {
		duration := time.Since(start)
		fmt.Printf("✅ 大数据批量创建成功: 200条记录, 耗时: %v\n", duration)
		fmt.Printf("   数据传输速率: %.2f 条/秒\n", 200/duration.Seconds())
	}

	cleanupTestData(engine)

	fmt.Println("\n🎉 生产级批量操作测试完成!")
	fmt.Println("================================")
}
