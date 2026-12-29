# 数据字典 · 成员 A 冻结契约

Parquet / Snappy；各表目录 data/warehouse/{ods,dwd}/表名/dt=yyyy-MM-dd/；dt 为虚拟 string 分区列。时间语义为 Asia/Shanghai，示例时间已转为本地时间。维表按日快照；金额元、里程公里、持续时间秒。

## ods_order

| 字段 | Spark 类型 | 说明 / 枚举 | 实际示例 |
|---|---|---|---|
| `order_id` | string | 唯一订单编号，合成编号以 YYYYMMDD 起始；缺失直接隔离 | 20261201O0020000 |
| `passenger_id` | string | 乘客维表关联键，不得缺失 | P0013175 |
| `driver_id` | string | 司机维表关联键；未接单可为空 | D0002970 |
| `pickup_region_id` | string | 上客区域；关键字段 | R0000032 |
| `dropoff_region_id` | string | 下客区域；必须命中同日区域维表 | R0000006 |
| `order_status` | string | COMPLETED / CANCELLED_PASSENGER / CANCELLED_DRIVER / TIMEOUT | COMPLETED |
| `create_time` | timestamp | 下单瞬时，业务解释用上海时间 | 2026-12-01 04:16:53 |
| `accept_time` | timestamp | 接单瞬时；未接单为空 | 2026-12-01 04:26:32 |
| `start_time` | timestamp | 行程开始瞬时；未完单为空 | 2026-12-01 04:31:18 |
| `end_time` | timestamp | 行程结束瞬时；未完单为空 | 2026-12-01 05:00:59 |
| `distance_km` | double | 公里；完单须 >0 且 ≤300 | 31.39 |
| `fare_amount` | double | 实付人民币元；完单须 >0；未完单为空 | 70.78 |
| `vehicle_type` | string | EXPRESS / COMFORT / PREMIER | EXPRESS |
| `dt` | string | 业务下单日或维度快照日；Hive 分区 yyyy-MM-dd | 2026-12-01 |

## ods_driver

| 字段 | Spark 类型 | 说明 / 枚举 | 实际示例 |
|---|---|---|---|
| `driver_id` | string | 司机维表关联键；未接单可为空 | D0000000 |
| `driver_name` | string | 合成司机名 | 司机0000000 |
| `city_id` | string | 所属城市（合成 C01） | C01 |
| `vehicle_type` | string | EXPRESS / COMFORT / PREMIER | EXPRESS |
| `register_date` | string | 注册日期 yyyy-MM-dd | 2020-01-01 |
| `driver_level` | string | BRONZE / SILVER / GOLD | BRONZE |
| `dt` | string | 业务下单日或维度快照日；Hive 分区 yyyy-MM-dd | 2026-12-01 |

## ods_passenger

| 字段 | Spark 类型 | 说明 / 枚举 | 实际示例 |
|---|---|---|---|
| `passenger_id` | string | 乘客维表关联键，不得缺失 | P0000000 |
| `city_id` | string | 所属城市（合成 C01） | C01 |
| `register_date` | string | 注册日期 yyyy-MM-dd | 2020-01-01 |
| `member_level` | string | STANDARD / SILVER / GOLD / PLATINUM | STANDARD |
| `dt` | string | 业务下单日或维度快照日；Hive 分区 yyyy-MM-dd | 2026-12-01 |

## ods_region

| 字段 | Spark 类型 | 说明 / 枚举 | 实际示例 |
|---|---|---|---|
| `region_id` | string | 区域快照维键 | R0000020 |
| `region_name` | string | 区域名称 | 商圈20 |
| `district_name` | string | 行政片区：东区/南区/西区/北区/中区 | 东区 |
| `region_type` | string | CBD / RESIDENTIAL / HUB / SUBURB | CBD |
| `dt` | string | 业务下单日或维度快照日；Hive 分区 yyyy-MM-dd | 2026-12-01 |

## dwd_order_detail

| 字段 | Spark 类型 | 说明 / 枚举 | 实际示例 |
|---|---|---|---|
| `order_id` | string | 唯一订单编号，合成编号以 YYYYMMDD 起始；缺失直接隔离 | 20261201O0000006 |
| `passenger_id` | string | 乘客维表关联键，不得缺失 | P0007017 |
| `driver_id` | string | 司机维表关联键；未接单可为空 | D0001166 |
| `pickup_region_id` | string | 上客区域；关键字段 | R0000032 |
| `dropoff_region_id` | string | 下客区域；必须命中同日区域维表 | R0000025 |
| `order_status` | string | COMPLETED / CANCELLED_PASSENGER / CANCELLED_DRIVER / TIMEOUT | COMPLETED |
| `create_time` | timestamp | 下单瞬时，业务解释用上海时间 | 2026-12-01 18:37:33 |
| `accept_time` | timestamp | 接单瞬时；未接单为空 | 2026-12-01 18:46:04 |
| `start_time` | timestamp | 行程开始瞬时；未完单为空 | 2026-12-01 18:48:44 |
| `end_time` | timestamp | 行程结束瞬时；未完单为空 | 2026-12-01 19:12:24 |
| `distance_km` | double | 公里；完单须 >0 且 ≤300 | 38.36 |
| `fare_amount` | double | 实付人民币元；完单须 >0；未完单为空 | 161.44 |
| `vehicle_type` | string | EXPRESS / COMFORT / PREMIER | PREMIER |
| `dt` | string | 业务下单日或维度快照日；Hive 分区 yyyy-MM-dd | 2026-12-01 |
| `pickup_region_name` | string | 上客区域名，同日维表 | 商圈32 |
| `pickup_region_type` | string | 上客区域类型，同 region_type 枚举 | CBD |
| `dropoff_region_name` | string | 下客区域名，同日维表 | 社区25 |
| `dropoff_region_type` | string | 下客区域类型，同 region_type 枚举 | RESIDENTIAL |
| `order_hour` | int | 上海时区下单小时 0–23 | 18 |
| `is_peak_hour` | int | 1=小时属于 7,8,9,17,18,19；其余 0 | 1 |
| `wait_sec` | long | 接单−下单；整数秒，未接单为空 | 511 |
| `trip_sec` | long | 结束−开始；整数秒，未完单为空 | 1420 |
| `is_completed` | int | 1=COMPLETED，其余 0 | 1 |
| `is_cancelled` | int | 1=CANCELLED*；TIMEOUT 不计取消 | 0 |

## dwd_order_dirty

| 字段 | Spark 类型 | 说明 / 枚举 | 实际示例 |
|---|---|---|---|
| `order_id` | string | 唯一订单编号，合成编号以 YYYYMMDD 起始；缺失直接隔离 | 20261201O0000006 |
| `passenger_id` | string | 乘客维表关联键，不得缺失 | P0007017 |
| `driver_id` | string | 司机维表关联键；未接单可为空 | D0001166 |
| `pickup_region_id` | string | 上客区域；关键字段 | R0000032 |
| `dropoff_region_id` | string | 下客区域；必须命中同日区域维表 | R0000025 |
| `order_status` | string | COMPLETED / CANCELLED_PASSENGER / CANCELLED_DRIVER / TIMEOUT | COMPLETED |
| `create_time` | timestamp | 下单瞬时，业务解释用上海时间 | 2026-12-01 18:37:32 |
| `accept_time` | timestamp | 接单瞬时；未接单为空 | 2026-12-01 18:46:03 |
| `start_time` | timestamp | 行程开始瞬时；未完单为空 | 2026-12-01 18:48:43 |
| `end_time` | timestamp | 行程结束瞬时；未完单为空 | 2026-12-01 19:12:23 |
| `distance_km` | double | 公里；完单须 >0 且 ≤300 | 38.36 |
| `fare_amount` | double | 实付人民币元；完单须 >0；未完单为空 | 161.44 |
| `vehicle_type` | string | EXPRESS / COMFORT / PREMIER | PREMIER |
| `dt` | string | 业务下单日或维度快照日；Hive 分区 yyyy-MM-dd | 2026-12-01 |
| `dirty_reason` | string | 唯一剔除原因：按 DUPLICATE_ORDER_ID → NULL_KEY_FIELD → INVALID_FARE_OR_DIST → TIME_INVERSION → UNKNOWN_REGION 优先 | DUPLICATE_ORDER_ID |
