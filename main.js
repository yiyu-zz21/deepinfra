const DEEPINFRA_URL = "https://api.deepinfra.com/v1/openai/chat/completions";

// ✅ 自定义 API Key（你控制）
const VALID_API_KEYS = ["sk-204631"];

const SUPPORTED_MODELS = [
  { id: "openai/gpt-oss-120b", object: "model" },
  { id: "moonshotai/Kimi-K2-Instruct", object: "model" },
  { id: "zai-org/GLM-4.5", object: "model" },
  { id: "Qwen/Qwen3-Coder-480B-A35B-Instruct-Turbo", object: "model" },
  { id: "deepseek-ai/DeepSeek-R1-0528-Turbo", object: "model" },
  { id: "deepseek-ai/DeepSeek-V3-0324-Turbo", object: "model" },
  { id: "meta-llama/Llama-4-Maverick-17B-128E-Instruct-Turbo", object: "model" }
];

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // ✅ CORS headers for browser compatibility
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, Authorization"
    };

    // Handle CORS preflight
    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }

    // ✅ 模型列表接口
    if (request.method === "GET" && url.pathname === "/v1/models") {
      return new Response(JSON.stringify({
        object: "list",
        data: SUPPORTED_MODELS
      }), {
        status: 200,
        headers: { 
          "Content-Type": "application/json",
          ...corsHeaders
        }
      });
    }

    // ✅ Chat completions 接口
    if (request.method === "POST" && url.pathname === "/v1/chat/completions") {
      const body = await request.text();
      const headers = new Headers(request.headers);

      // ✅ 验证你自定义的 API Key
      const auth = headers.get("Authorization");
      const key = auth?.replace("Bearer ", "").trim();
      if (!key || !VALID_API_KEYS.includes(key)) {
        return new Response("Unauthorized", { 
          status: 401,
          headers: corsHeaders
        });
      }

      const parsed = JSON.parse(body);
      const isStream = parsed.stream === true;

      // ✅ 构造伪造请求头（模拟匿名访问）
      const forwardHeaders = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0",
        "Origin": "https://deepinfra.com",
        "Referer": "https://deepinfra.com/",
        "x-deepinfra-source": "web-page"
      };

      const response = await fetch(DEEPINFRA_URL, {
        method: "POST",
        headers: forwardHeaders,
        body
      });

      if (!isStream) {
        const result = await response.text();
        return new Response(result, {
          status: response.status,
          headers: { 
            "Content-Type": "application/json",
            ...corsHeaders
          }
        });
      }

      // ✅ 流式响应处理（SSE）
      const { readable, writable } = new TransformStream();
      const writer = writable.getWriter();
      const encoder = new TextEncoder();
      const decoder = new TextDecoder();

      // Process stream in background
      ctx.waitUntil((async () => {
        const reader = response.body?.getReader();
        let isInThinkBlock = false;
        let bufferedThinkContent = "";
        let buffer = "";

        try {
          while (reader) {
            const { done, value } = await reader.read();
            if (done) break;
            
            const chunk = decoder.decode(value, { stream: true });
            buffer += chunk;
            
            const lines = buffer.split("\n");
            buffer = lines.pop() || ""; // Keep incomplete line in buffer
            
            for (const line of lines) {
              if (line.startsWith("data: ")) {
                const jsonText = line.slice(6);
                if (jsonText === "[DONE]") {
                  if (isInThinkBlock && bufferedThinkContent) {
                    const output = `data: ${JSON.stringify({ 
                      choices: [{ 
                        delta: { 
                          content: `<think>${bufferedThinkContent}</think>` 
                        } 
                      }] 
                    })}\n\n`;
                    await writer.write(encoder.encode(output));
                    bufferedThinkContent = "";
                    isInThinkBlock = false;
                  }
                  await writer.write(encoder.encode("data: [DONE]\n\n"));
                  break;
                }
                
                try {
                  const parsed = JSON.parse(jsonText);
                  const delta = parsed.choices[0].delta;
                  let contentToSend = null;

                  if (delta.reasoning_content !== undefined && delta.reasoning_content !== null) {
                    if (delta.reasoning_content) {
                      bufferedThinkContent += delta.reasoning_content;
                    }
                    isInThinkBlock = true;
                  } else if (delta.content !== undefined && delta.content !== null && !isInThinkBlock) {
                    contentToSend = delta.content;
                  } else if (delta.content !== undefined && delta.content !== null && isInThinkBlock) {
                    if (bufferedThinkContent) {
                      const thinkOutput = `data: ${JSON.stringify({ 
                        choices: [{ 
                          delta: { 
                            content: `<think>${bufferedThinkContent}</think>` 
                          } 
                        }] 
                      })}\n\n`;
                      await writer.write(encoder.encode(thinkOutput));
                      bufferedThinkContent = "";
                      isInThinkBlock = false;
                    }
                    contentToSend = delta.content;
                  }

                  if (contentToSend !== null) {
                    const output = `data: ${JSON.stringify({ 
                      choices: [{ 
                        delta: { 
                          content: contentToSend 
                        } 
                      }] 
                    })}\n\n`;
                    await writer.write(encoder.encode(output));
                  }
                } catch (_) {
                  // 忽略解析错误
                }
              }
            }
          }

          // Process any remaining buffer
          if (buffer && buffer.startsWith("data: ")) {
            // Process remaining line if it's complete
            const jsonText = buffer.slice(6);
            if (jsonText !== "[DONE]") {
              try {
                const parsed = JSON.parse(jsonText);
                // Process as above...
              } catch (_) {}
            }
          }

          if (isInThinkBlock && bufferedThinkContent) {
            const output = `data: ${JSON.stringify({ 
              choices: [{ 
                delta: { 
                  content: `<think>${bufferedThinkContent}</think>` 
                } 
              }] 
            })}\n\n`;
            await writer.write(encoder.encode(output));
          }
        } catch (error) {
          console.error("Stream processing error:", error);
        } finally {
          await writer.close();
        }
      })());

      return new Response(readable, {
        status: 200,
        headers: {
          "Content-Type": "text/event-stream",
          "Cache-Control": "no-cache",
          "Connection": "keep-alive",
          ...corsHeaders
        }
      });
    }

    return new Response("Not Found", { 
      status: 404,
      headers: corsHeaders
    });
  }
};