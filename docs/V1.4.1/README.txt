Node Scheduler V1.4.1 软件设计文档集
解压后双击 index.html；19 份 HTML，沿用 V1.3 导航、明暗主题、离线检索及打印。
examples/ 包含三个可供实现参考的 app.json，不是已验证的运行程序。
V1.4：App Registry；固定 data.written Topic；Bucket/Key 匹配；Task 动态创建；ABI v2。
沿用 V1.3 单节点、四进程、五层实现架构及调度/资源机制。
设计取值：Bucket 归属唯一 App、BY_NAME 优先、单规则 functions 数组、无 DIRECT、无在线注销/更新；需评审确认。
尚未实现或实机验证；不宣称专业总线或元戎策略已经接入。
