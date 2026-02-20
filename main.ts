import { serve } from "https://deno.land/std@0.190.0/http/server.ts";

const UUID = "ad464010-09c3-431d-91b3-46960f25243e"; // သင်နှစ်သက်ရာ UUID ပြောင်းလဲနိုင်သည်
const PORT = 8080;

async function handleRequest(request: Request): Promise<Response> {
  // Upgrade to WebSocket
  if (request.headers.get("upgrade") !== "websocket") {
    return new Response("VLESS Server Status: Online", { status: 200 });
  }

  const { socket, response } = Deno.upgradeWebSocket(request);

  socket.onopen = () => console.log("--- Client Connected ---");

  socket.onmessage = async (event) => {
    if (!(event.data instanceof ArrayBuffer)) return;
    
    const buffer = event.data;
    const view = new DataView(buffer);
    
    // VLESS Header Parsing (Simplified for WS)
    // Byte 0: Version (0), Byte 1-16: UUID
    if (view.getUint8(0) !== 0) return; 

    // Extract Address and Port from VLESS Header
    const command = view.getUint8(17); // 1: TCP
    const port = view.getUint16(18);
    const addressType = view.getUint8(20); // 1: IPv4, 2: Domain, 3: IPv6
    
    let address = "";
    let dataOffset = 21;

    if (addressType === 2) { // Domain name
      const domainLength = view.getUint8(21);
      address = new TextDecoder().decode(buffer.slice(22, 22 + domainLength));
      dataOffset = 22 + domainLength;
    } else if (addressType === 1) { // IPv4
      address = Array.from(new Uint8Array(buffer.slice(21, 25))).join('.');
      dataOffset = 25;
    }

    const initialData = buffer.slice(dataOffset);

    try {
      // Connect to Target Destination (Proxying)
      const conn = await Deno.connect({ hostname: address, port: port });
      
      // Response back to client (VLESS Response: [Version 0, Add-on Length 0])
      socket.send(new Uint8Array([0, 0]));

      // Send the first chunk of data
      if (initialData.byteLength > 0) {
        await conn.write(new Uint8Array(initialData));
      }

      // Stream data: Target TCP -> WebSocket Client
      (async () => {
        const buf = new Uint8Array(16384);
        try {
          while (true) {
            const n = await conn.read(buf);
            if (n === null) break;
            if (socket.readyState === WebSocket.OPEN) {
              socket.send(buf.subarray(0, n));
            }
          }
        } catch { /* connection closed */ }
      })();

      // Stream data: WebSocket Client -> Target TCP
      socket.onmessage = async (e) => {
        if (e.data instanceof ArrayBuffer) {
          try {
            await conn.write(new Uint8Array(e.data));
          } catch { conn.close(); }
        }
      };

    } catch (err) {
      console.error(`Failed to connect to ${address}:${port}`);
      socket.close();
    }
  };

  socket.onclose = () => console.log("--- Client Disconnected ---");
  return response;
}

console.log(`VLESS Server is running on port ${PORT}`);
await serve(handleRequest, { port: PORT });
