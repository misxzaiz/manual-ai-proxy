# Manual AI Proxy

一个伪装成 OpenAI Chat Completions API 的人工智障中间层。

**核心思想**：对外协议完全兼容 OpenAI，对内将请求推送到手机端 Web 面板，由真人手动回复。

默认开启**超时自动回复**（3 分钟无人回复时自动应答调用方）。

## 快速开始

```bash
# 安装依赖
npm install

# 启动服务（默认 9825 端口）
npm start

# 或自定义超时
TIMEOUT_SEC=60 npm start

# 浏览器打开
open http://localhost:9825              # 宣传首页（炫酷动画）
open http://localhost:9825/manualai     # 人工智障面板
```

## API 使用

所有请求与 OpenAI `/v1/chat/completions` 协议完全一致（支持 `stream` / `tools` / `tool_choice` / 图片 / 视频）。

### 非流式请求

```bash
curl http://localhost:9825/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o",
    "messages": [{"role": "user", "content": "讲个笑话"}],
    "stream": false
  }'
```

### 流式请求（SSE）

```bash
curl -N http://localhost:9825/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o",
    "messages": [{"role": "user", "content": "讲个笑话"}],
    "stream": true
  }'
```

### 带工具调用

```bash
curl http://localhost:9825/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-4o",
    "messages": [{"role": "user", "content": "上海今天天气怎么样？"}],
    "tools": [{
      "type": "function",
      "function": {
        "name": "get_weather",
        "description": "获取天气",
        "parameters": {
          "type": "object",
          "properties": {
            "city": {"type": "string", "description": "城市"},
            "date": {"type": "string", "description": "日期"}
          },
          "required": ["city"]
        }
      }
    }],
    "tool_choice": "auto",
    "stream": false
  }'
```

面板会解析 `parameters` schema，自动生成表单；操作员在面板填写后，工具以 `tool_calls` 标准格式返给调用方。

### 会话聚合（Claude Code 场景）

调用方**一轮对话会发出多个并行请求**（主请求 + 工具延续 + 并行子代理）。服务端自动识别并将它们聚合为一个会话：

- **前缀匹配**：请求消息序列是某个已开会话消息序列的严格超集 → 判定为同轮延续，并入该会话
- **显式指定**：通过 `session_id` 字段或 `x-session-id` 请求头强制归入指定会话

```bash
curl http://localhost:9825/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "x-session-id: my-round-1" \
  -d '{"model":"gpt-4o","messages":[{"role":"user","content":"写个贪吃蛇"}]}'
```

### 超时自动回复

- 全局默认 **180 秒**，可在面板「超时」设置中修改，也可在请求中指定：

```bash
curl http://localhost:9825/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o","timeout_sec":30,"messages":[{"role":"user","content":"这条 30 秒内没人回就自动应答"}]}'
```

- 面板接受会话后倒计时开始；超时未回复，服务端自动向调用方返回配置的默认文案
- 操作员回复后倒计时重置，会话恢复人工处理

### 上传文件

```bash
curl http://localhost:9825/upload \
  -H "Content-Type: application/json" \
  -d '{"file": "data:image/png;base64,iVBORw0KGgo..."}'
```

## 工作流程

1. 调用方发送请求 → API 挂起等待（兼容 `stream` 的 SSE 长连接）
2. 同轮多请求自动汇聚为一个会话，显示在面板
3. 真人「接受会话」→ 查看完整对话上下文（含工具调用链）
4. 真人选择回复方式：
   - **文本**：打字回复，SSE 流式逐字返回
   - **工具调用**：从会话工具盒打开 schema 表单，或「编辑重发」已有调用
   - **多模态**：上传图片/视频附文字回复
5. 回复以标准 OpenAI 格式返回给调用方
6. 无人回复 → 到达超时后自动应答

## 面板功能

- **会话列表**：待接受 / 进行中 / 已完成三级筛选，搜索、未读角标
- **会话详情**：完整消息流（用户 / AI / 真人回复 / 工具调用链 / 自动应答标记）
- **工具盒子**：输入框上方横条展示会话上下文中的工具（来自请求 `tools` 定义），点击打开 schema 驱动表单抽屉
- **schema 表单**：`properties` 自动生成字段（enum / number / 多行文本），必填标注，JSON 实时预览
- **工具节点**：每次工具调用显示参数 JSON、「复制参数」「编辑重发」（回填旧参数）
- **回给策略**：最早未回 / 最新切换
- **超时自动回复**：默认 3 分钟可配置，倒计时显示，支持「立即自动应答」
- **快捷话术**：预设回复一键插入
- **深色模式**：跟随设置切换（纯 CSS 变量）
- **响应速度**：流式 1-10x 可调
- **零 emoji**：全部图标用内联 SVG 绘制

## 技术细节

- `server.js`：Express + ws，内存会话模型（无数据库）
- `public/index.html`：前后面板，移动优先，桌面双栏自适应
- 客户端断连的请求会保留在会话中供面板回复（响应自动丢弃），硬超时/清理兜底防泄漏