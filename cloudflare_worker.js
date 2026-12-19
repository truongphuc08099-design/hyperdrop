// Cloudflare Worker — Domain cố định MIỄN PHÍ 24/7 cho HyperDrop trên Render (Hỗ trợ đầy đủ HTTP + WebSocket P2P/Relay)
// Cron Trigger BẮT BUỘC NÊN BẬT (Settings -> Trigger Events -> Cron Triggers): */10 * * * * (10 phút ping 1 lần để Render Free không bị ngủ sau 15 phút)

const KV_KEY = "hyperdrop_url";
const UPDATE_SECRET = "hyperdrop2026";

function getKv(env) {
  return env.hyperdrop || env.HYPERDROP || env.hyperdrop_url || env.REDIRECT_KV;
}

export default {
  async fetch(request, env) {
    const kv = getKv(env);
    if (!kv) {
      return new Response("Chưa gắn KV Binding (tên biến: hyperdrop) trong Settings -> Bindings!", {
        status: 500,
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }

    const incomingUrl = new URL(request.url);

    // Endpoint nội bộ cập nhật URL backend (dùng nếu đổi URL Render)
    if (incomingUrl.pathname === "/__update_tunnel" && request.method === "POST") {
      const secret = request.headers.get("x-update-secret") || "";
      if (secret !== UPDATE_SECRET) {
        return new Response(JSON.stringify({ detail: "Sai mật khẩu cập nhật." }), {
          status: 403,
          headers: { "content-type": "application/json; charset=utf-8" },
        });
      }
      const newUrl = (await request.text()).trim().replace(/\/+$/, "");
      if (!newUrl.startsWith("https://")) {
        return new Response(JSON.stringify({ detail: "URL backend không hợp lệ." }), {
          status: 400,
          headers: { "content-type": "application/json; charset=utf-8" },
        });
      }
      await kv.put(KV_KEY, newUrl);
      return new Response(JSON.stringify({ ok: true, saved: newUrl }), {
        status: 200,
        headers: { "content-type": "application/json; charset=utf-8" },
      });
    }

    const targetBase = await kv.get(KV_KEY);
    if (!targetBase) {
      return new Response(
        `<!DOCTYPE html><html lang="vi"><head><meta charset="utf-8"><title>HyperDrop Chưa Cấu Hình</title></head>
        <body style="font-family:system-ui;background:#070b14;color:#f1f5f9;display:grid;place-items:center;min-height:100vh;margin:0;text-align:center;padding:24px">
          <div>
            <h2>HyperDrop chưa cấu hình URL Render trong Cloudflare KV</h2>
            <p style="color:#94a3b8">Vào Workers KV <code>hyperdrop_url</code> thêm Key <code>hyperdrop_url</code> = <code>https://ten-app.onrender.com</code>.</p>
          </div>
        </body></html>`,
        { status: 503, headers: { "content-type": "text/html; charset=utf-8" } }
      );
    }

    const cleanBase = targetBase.trim().replace(/\/+$/, "");
    const targetUrl = new URL(incomingUrl.pathname + incomingUrl.search, cleanBase);

    // Full transparent WebSocket proxy (cho Signaling P2P + Relay 0-Disk!)
    const upgradeHeader = request.headers.get("Upgrade");
    if (upgradeHeader && upgradeHeader.toLowerCase() === "websocket") {
      const wsHeaders = new Headers(request.headers);
      wsHeaders.delete("host");
      wsHeaders.set("x-forwarded-host", incomingUrl.host);
      wsHeaders.set("x-forwarded-proto", "https");
      return fetch(targetUrl.toString(), {
        method: "GET",
        headers: wsHeaders,
      });
    }

    const headers = new Headers(request.headers);
    headers.delete("host");
    headers.set("x-forwarded-host", incomingUrl.host);
    headers.set("x-forwarded-proto", "https");

    const init = {
      method: request.method,
      headers,
      redirect: "manual",
    };

    if (!["GET", "HEAD"].includes(request.method.toUpperCase())) {
      init.body = request.body;
    }

    try {
      const upstream = await fetch(targetUrl.toString(), init);
      const respHeaders = new Headers(upstream.headers);
      respHeaders.set("x-hyperdrop-proxy", "cloudflare-worker-render");

      return new Response(upstream.body, {
        status: upstream.status,
        statusText: upstream.statusText,
        headers: respHeaders,
      });
    } catch (err) {
      return new Response(
        JSON.stringify({
          detail: "Không kết nối được tới máy chủ HyperDrop trên Render (server có thể đang thức dậy, vui lòng thử lại sau 15-30 giây).",
          error: String(err),
        }),
        { status: 502, headers: { "content-type": "application/json; charset=utf-8" } }
      );
    }
  },

  // Cron Trigger (*/10 * * * *) giữ Render Free luôn thức 24/7 (Render có 750 giờ miễn phí/tháng)
  async scheduled(event, env, ctx) {
    const kv = getKv(env);
    if (!kv) return;
    const targetBase = await kv.get(KV_KEY);
    if (!targetBase) return;
    const healthUrl = `${targetBase.trim().replace(/\/+$/, "")}/api/health`;
    ctx.waitUntil(
      fetch(healthUrl, {
        method: "GET",
        headers: { "User-Agent": "HyperDrop-KeepAlive/2.0" },
      }).catch(() => {})
    );
  },
};
