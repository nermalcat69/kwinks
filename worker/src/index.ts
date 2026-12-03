import { Container, getContainer } from "@cloudflare/containers";

/** One chat room: a Go process that relays chat and WebRTC signaling. */
export class Room extends Container {
  defaultPort = 8080;
  sleepAfter = "10m";
}

const ROOM = /^\/rooms\/([A-Za-z0-9_-]{1,64})\/ws$/;

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const room = new URL(request.url).pathname.match(ROOM)?.[1];
    if (!room) return new Response("kwinks: connect to /rooms/<name>/ws?name=<you>", { status: 404 });
    if (request.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
    return getContainer(env.ROOM, room).fetch(request);
  },
} satisfies ExportedHandler<Env>;
