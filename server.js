const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
setInterval(() => {
  wss.clients.forEach((w) => { if (w.isAlive === false) return w.terminate(); w.isAlive = false; try { w.ping(); } catch {} });
}, 25000);
const PORT = process.env.PORT || 3000;
app.use(express.json({ limit: "80mb" }));

const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, "data", "store.json");
const users = {};
const chats = {};
const sessions = {};
let nextEarliest = 1;
function loadStore() {
  try {
    const x = JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
    Object.assign(users, x.users || {}); Object.assign(chats, x.chats || {});
    Object.assign(sessions, x.sessions || {}); nextEarliest = Math.max(1, Number(x.nextEarliest) || Object.keys(users).length + 1);
  } catch (e) { if (e.code !== "ENOENT") console.error("Не удалось прочитать базу:", e.message); }
}
let saveTimer;
function saveStore() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    try { fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true }); const tmp = DATA_FILE + ".tmp";
      fs.writeFileSync(tmp, JSON.stringify({ users, chats, sessions, nextEarliest }), "utf8"); fs.renameSync(tmp, DATA_FILE);
    } catch (e) { console.error("Не удалось сохранить базу:", e.message); }
  }, 120);
}
loadStore();
const sockets = new Map();

function hash(p, u) {
  return crypto.createHash("sha256").update(u + ":" + p).digest("hex");
}
function uid() {
  return Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
}

chats["general"] = {
  meta: { id: "general", type: "server", title: "Общий сервер", owner: "system", members: [] },
  messages: []
};

const away = new Set();
function isOn(n) {
  for (const [w, nm] of sockets) if (nm === n && !away.has(w) && w.readyState === 1) return true;
  return false;
}
function presMsg(n) {
  const p = publicUser(users[n]);
  return { t: "pres", d: { name: n, online: p.online, seen: p.seen } };
}
function publicUser(u) {
  if (!u) return null;
  const { hash: _, ...rest } = u;
  const hidden = u.hideOnline || u.status === "off";
  rest.online = !hidden && isOn(u.name);
  if (hidden) rest.seen = null;
  return rest;
}

function broadcast(msg, exceptWs = null) {
  const data = JSON.stringify(msg);
  for (const [ws] of sockets) {
    if (ws !== exceptWs && ws.readyState === 1) ws.send(data);
  }
}

function send(ws, msg) {
  if (ws.readyState === 1) ws.send(JSON.stringify(msg));
}

wss.on("connection", (ws) => {
  let me = null;
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const { t, d } = msg;

    if (t === "register") {
      const n = (d.user || "").trim().toLowerCase().replace(/^@/, "");
      if (!/^[a-z0-9_]{3,20}$/.test(n)) return send(ws, { t: "err", d: "Ник: 3–20 символов a-z 0-9 _" });
      if ((d.pass || "").length < 4) return send(ws, { t: "err", d: "Пароль минимум 4 символа" });
      if (users[n]) return send(ws, { t: "err", d: "Этот ник занят" });
      users[n] = {
        name: n, hash: hash(d.pass, n), display: n, bio: "", hype: 0, msgs: 0, fk: 50,
        earliest: nextEarliest <= 100 ? nextEarliest : null, usernames: [n], virtualNumbers: [], profileViews: 0, cards: 0, sapphires: 0,
        inv: [], stickers: [], verified: n === "tfp", frame: "pio", font: "n",
        status: "on", created: Date.now(), seen: Date.now(), blacklist: [], hideOnline: false,
        wallpaper: null, banner: null, bannerType: "color", statusMedia: null
      };
      nextEarliest++;
      if (!chats.general.meta.members.includes(n)) chats.general.meta.members.push(n);
      const token = uid();
      sessions[token] = n;
      me = n;
      sockets.set(ws, n);
      send(ws, { t: "auth", d: { token, user: publicUser(users[n]) } });
      broadcast({ t: "user", d: publicUser(users[n]) }, ws);
      send(ws, { t: "sync", d: { users: Object.fromEntries(Object.entries(users).map(([k,v]) => [k, publicUser(v)])), chats: Object.fromEntries(Object.entries(chats).map(([k,v]) => [k, { meta:v.meta, messages:(v.messages||[]).slice(-300) }])) } });
      saveStore(); return;
    }

    if (t === "login") {
      const n = (d.user || "").trim().toLowerCase().replace(/^@/, "");
      const u = users[n];
      if (!u || u.hash !== hash(d.pass, n)) return send(ws, { t: "err", d: "Неверный ник или пароль" });
      if (u.banned) return send(ws, { t: "err", d: "Аккаунт заблокирован" });
      const token = uid();
      sessions[token] = n;
      me = n;
      sockets.set(ws, n);
      u.seen = Date.now();
      send(ws, { t: "auth", d: { token, user: publicUser(u) } });
      broadcast(presMsg(n), ws); saveStore();
      return;
    }

    if (t === "resume") {
      const n = sessions[d.token];
      if (!n || !users[n]) return send(ws, { t: "needAuth" });
      me = n;
      sockets.set(ws, n);
      users[n].seen = Date.now();
      send(ws, { t: "auth", d: { token: d.token, user: publicUser(users[n]) } });
      broadcast(presMsg(n), ws); saveStore();
      return;
    }

    if (!me) return send(ws, { t: "needAuth" });

    if (t === "vis") {
      if (d && d.v) away.delete(ws);
      else { away.add(ws); if (users[me]) users[me].seen = Date.now(); }
      broadcast(presMsg(me));
      return;
    }

    if (t === "sync") {
      const allUsers = {};
      for (const [k, v] of Object.entries(users)) allUsers[k] = publicUser(v);
      const allChats = {};
      for (const [k, v] of Object.entries(chats)) {
        allChats[k] = { meta: v.meta, messages: v.messages.slice(-300) };
      }
      send(ws, { t: "sync", d: { users: allUsers, chats: allChats } });
      return;
    }

    if (t === "upd") {
      const u = users[me];
      if (!u) return;
      const allow = ["display","bio","bday","photo","banner","bannerType","music","frame","font","status","hideOnline","wallpaper","statusMedia","blacklist","stickers"];
      for (const k of allow) if (d[k] !== undefined) u[k] = d[k];
      u.seen = Date.now();
      broadcast({ t: "user", d: publicUser(u) }); saveStore();
      return;
    }

    if (t === "createServer") {
      const id = "s~" + uid().slice(0, 8);
      chats[id] = {
        meta: { id, type: "server", title: (d.title || "Сервер").slice(0, 40), owner: me, members: [me], ts: Date.now() },
        messages: []
      };
      broadcast({ t: "chatMeta", d: chats[id].meta });
      return;
    }

    if (t === "createGroup") {
      const id = "g~" + uid().slice(0, 8);
      const members = Array.isArray(d.members) ? [...new Set([me, ...d.members])] : [me];
      chats[id] = {
        meta: { id, type: "group", title: (d.title || "Группа").slice(0, 40), owner: me, members, ts: Date.now() },
        messages: []
      };
      broadcast({ t: "chatMeta", d: chats[id].meta });
      return;
    }

    if (t === "updateGroup") {
      const c = chats[d.id];
      if (!c || c.meta.type !== "group") return send(ws, { t: "err", d: "Группа не найдена" });
      if (c.meta.owner !== me) return send(ws, { t: "err", d: "Только владелец" });
      if (d.title) c.meta.title = String(d.title).slice(0, 40);
      if (Array.isArray(d.members)) c.meta.members = [...new Set([me, ...d.members])];
      broadcast({ t: "chatMeta", d: c.meta });
      return;
    }

    if (t === "deleteGroup") {
      const c = chats[d.id];
      if (!c || c.meta.type !== "group") return send(ws, { t: "err", d: "Группа не найдена" });
      if (c.meta.owner !== me) return send(ws, { t: "err", d: "Только владелец" });
      delete chats[d.id];
      broadcast({ t: "chatDeleted", d: { id: d.id } });
      return;
    }

    if (t === "leaveGroup") {
      const c = chats[d.id];
      if (!c || c.meta.type !== "group") return;
      if (c.meta.owner === me) return send(ws, { t: "err", d: "Владелец не может выйти — удалите группу" });
      c.meta.members = (c.meta.members || []).filter(x => x !== me);
      broadcast({ t: "chatMeta", d: c.meta });
      return;
    }

    if (t === "joinServer") {
      const c = chats[d.id];
      if (!c || c.meta.type !== "server") return send(ws, { t: "err", d: "Сервер не найден" });
      if (!c.meta.members.includes(me)) c.meta.members.push(me);
      broadcast({ t: "chatMeta", d: c.meta });
      return;
    }

    if (t === "msg") {
      let cid = d.cid;
      if (d.to) {
        const peer = String(d.to).trim().toLowerCase().replace(/^@/, "");
        if (!users[peer] || peer === me) return send(ws, { t: "err", d: "Пользователь не найден" });
        cid = [me, peer].sort().join("_");
        if (!chats[cid]) {
          chats[cid] = { meta: { id: cid, type: "dm", members: [me, peer], ts: Date.now() }, messages: [] };
          broadcast({ t: "chatMeta", d: chats[cid].meta });
        }
      }
      const c = chats[cid];
      if (!c) return send(ws, { t: "err", d: "Чат не найден" });
      if (c.meta.type === "server" && cid !== "general" && !(c.meta.members || []).includes(me))
        return send(ws, { t: "err", d: "Сначала вступите на сервер" });
      if (c.meta.type === "group" && !(c.meta.members || []).includes(me))
        return send(ws, { t: "err", d: "Вы не в этой группе" });
      if (c.meta.type === "channel" && c.meta.owner !== me)
        return send(ws, { t: "err", d: "Публиковать может только владелец канала" });
      if (c.meta.type === "dm") {
        const other = (c.meta.members || []).find(x => x !== me);
        if ((users[me].blacklist || []).includes(other) || (users[other]?.blacklist || []).includes(me))
          return send(ws, { t: "err", d: "Пользователь заблокирован" });
      }
      const m = {
        id: uid(), from: me, ts: Date.now(),
        text: d.text || null, reply: d.reply || null, gift: d.gift || null,
        photo: d.photo || null, sticker: d.sticker || null, reactions: {}
      };
      c.messages.push(m);
      if (c.messages.length > 500) c.messages = c.messages.slice(-400);
      const u = users[me];
      u.hype = (u.hype || 0) + 1;
      u.msgs = (u.msgs || 0) + 1;
      u.seen = Date.now();
      broadcast({ t: "msg", d: { cid, msg: m } });
      broadcast({ t: "user", d: publicUser(u) }); saveStore();
      return;
    }

    if (t === "react") {
      const c = chats[d.cid];
      if (!c) return;
      const m = c.messages.find(x => x.id === d.mid);
      if (!m) return;
      m.reactions = m.reactions || {};
      const list = m.reactions[d.emoji] ? [...m.reactions[d.emoji]] : [];
      const idx = list.indexOf(me);
      if (idx >= 0) list.splice(idx, 1); else list.push(me);
      if (list.length) m.reactions[d.emoji] = list; else delete m.reactions[d.emoji];
      broadcast({ t: "react", d: { cid: d.cid, mid: d.mid, reactions: m.reactions } }); saveStore();
      return;
    }

    if (t === "seen") {
      if (users[me]) users[me].seen = Date.now();
      return;
    }

    if (t === "profileView") {
      const target = users[String(d.user || "").toLowerCase()];
      if (!target) return send(ws, { t: "err", d: "Профиль не найден" });
      if (target.name !== me) { target.profileViews = (target.profileViews || 0) + 1; target.lastProfileView = Date.now(); broadcast({ t: "user", d: publicUser(target) }); saveStore(); }
      return;
    }
    if (t === "buyVirtualNumber") {
      const u = users[me]; const number = String(d.number || "").trim();
      if (!/^\d{1,20}$/.test(number)) return send(ws, { t: "err", d: "Номер должен содержать только цифры" });
      if ((u.virtualNumbers || []).length >= 3) return send(ws, { t: "err", d: "Можно добавить максимум 3 номера" });
      if (u.fk < 100) return send(ws, { t: "err", d: "Нужно 100 ФК" });
      if (Object.values(users).some(x => (x.virtualNumbers || []).includes(number))) return send(ws, { t: "err", d: "Этот номер уже занят" });
      u.fk -= 100; u.virtualNumbers = [...(u.virtualNumbers || []), number]; send(ws, { t: "user", d: publicUser(u) }); broadcast({ t: "user", d: publicUser(u) }); saveStore(); return;
    }
    if (t === "buyUsername") {
      const u = users[me], name = String(d.username || "").trim().toLowerCase().replace(/^@/, "");
      if (!/^[a-z0-9_]{3,20}$/.test(name)) return send(ws, { t: "err", d: "Юзернейм: 3–20 символов a-z, 0-9, _" });
      if (users[name] || Object.values(users).some(x => (x.usernames || []).includes(name))) return send(ws, { t: "err", d: "Юзернейм занят" });
      if (u.fk < 300) return send(ws, { t: "err", d: "Нужно 300 ФК" });
      u.fk -= 300; u.usernames = [...new Set([...(u.usernames || [me]), name])];
      broadcast({ t: "user", d: publicUser(u) }); send(ws, { t: "user", d: publicUser(u) }); saveStore(); return;
    }
    if (t === "createChannel") {
      const title = String(d.title || "").trim().slice(0, 48), username = String(d.username || "").trim().toLowerCase().replace(/^@/, "");
      if (!title || !/^[a-z0-9_]{4,24}$/.test(username)) return send(ws, { t: "err", d: "Укажите название и юзернейм канала (4–24 символа)" });
      if (Object.values(chats).some(c => c.meta?.username === username)) return send(ws, { t: "err", d: "Юзернейм канала занят" });
      const id = "c~" + uid().slice(0, 10); chats[id] = { meta: { id, type: "channel", title, username, owner: me, members: [me], ts: Date.now(), public: true }, messages: [] };
      broadcast({ t: "chatMeta", d: chats[id].meta }); saveStore(); return;
    }
    if (t === "joinChannel") {
      const c = Object.values(chats).find(x => x.meta?.type === "channel" && x.meta.username === String(d.username || "").replace(/^@/, "").toLowerCase());
      if (!c) return send(ws, { t: "err", d: "Канал не найден" });
      c.meta.members = [...new Set([...(c.meta.members || []), me])]; send(ws, { t: "chatMeta", d: c.meta }); saveStore(); return;
    }
    if (t === "convertSapphires") {
      const u = users[me], amount = Math.floor(Number(d.fk) || 0);
      if (amount < 100 || amount > u.fk) return send(ws, { t: "err", d: "Минимум 100 ФК и проверьте баланс" });
      u.fk -= amount; u.sapphires = (u.sapphires || 0) + amount * 0.0025; u.cards = (u.cards || 0) + amount * 0.0025;
      send(ws, { t: "user", d: publicUser(u) }); broadcast({ t: "user", d: publicUser(u) }); saveStore(); return;
    }
    if (t === "giftCashout") {
      const u = users[me], index = Number(d.index), item = (u.inv || [])[index];
      if (!item) return send(ws, { t: "err", d: "Подарок не найден" });
      const value = Math.max(1, Math.floor((Number(item.p) || 0) * 0.5));
      u.inv.splice(index, 1); u.fk = (u.fk || 0) + value;
      send(ws, { t: "user", d: publicUser(u) }); broadcast({ t: "user", d: publicUser(u) }); saveStore(); return;
    }

    if (t === "admin" && me === "tfp") {
      const target = users[d.user];
      if (!target) return send(ws, { t: "err", d: "Не найден" });
      if (d.action === "fk") target.fk = Math.max(0, (target.fk || 0) + (d.n || 0));
      if (d.action === "verify") target.verified = !!d.v;
      if (d.action === "ban") target.banned = !!d.v;
      broadcast({ t: "user", d: publicUser(target) });
      send(ws, { t: "ok", d: "Готово" }); saveStore();
      return;
    }
  });

  ws.on("close", () => {
    sockets.delete(ws);
    away.delete(ws);
    if (me && users[me]) {
      users[me].seen = Date.now();
      broadcast(presMsg(me)); saveStore();
    }
  });
});


function adminFromRequest(req) { const auth = String(req.headers.authorization || ""); const token = auth.startsWith("Bearer ") ? auth.slice(7) : ""; return sessions[token] === "tfp"; }
function databaseSnapshot() { return { version: 1, exportedAt: new Date().toISOString(), users, chats, sessions, nextEarliest }; }
function writeStoreNow() { fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true }); const tmp = DATA_FILE + ".tmp"; fs.writeFileSync(tmp, JSON.stringify({ users, chats, sessions, nextEarliest }), "utf8"); fs.renameSync(tmp, DATA_FILE); }
app.get("/admin/database", (req, res) => { if (!adminFromRequest(req)) return res.status(403).json({ error: "Доступ запрещён" }); res.setHeader("Content-Disposition", 'attachment; filename="tfp-database-backup.json"'); res.type("application/json").send(JSON.stringify(databaseSnapshot(), null, 2)); });
app.post("/admin/database", (req, res) => {
  if (!adminFromRequest(req)) return res.status(403).json({ error: "Доступ запрещён" });
  const data = req.body && (req.body.database || req.body);
  if (!data || typeof data !== "object" || !data.users || typeof data.users !== "object" || !data.chats || typeof data.chats !== "object") return res.status(400).json({ error: "Некорректный файл базы данных" });
  if (Object.keys(data.users).length > 100000 || Object.keys(data.chats).length > 100000) return res.status(413).json({ error: "Слишком большая база данных" });
  for (const k of Object.keys(users)) delete users[k]; for (const k of Object.keys(chats)) delete chats[k]; for (const k of Object.keys(sessions)) delete sessions[k];
  Object.assign(users, data.users); Object.assign(chats, data.chats); Object.assign(sessions, data.sessions || {}); nextEarliest = Math.max(1, Number(data.nextEarliest) || Object.keys(users).length + 1);
  try { writeStoreNow(); } catch (e) { console.error("DB import failed:", e); return res.status(500).json({ error: "Не удалось записать базу на диск" }); }
  broadcast({ t: "sync", d: { users: Object.fromEntries(Object.entries(users).map(([k,v]) => [k, publicUser(v)])), chats: Object.fromEntries(Object.entries(chats).map(([k,v]) => [k, { meta:v.meta, messages:(v.messages||[]).slice(-300) }])) } });
  res.json({ ok: true, users: Object.keys(users).length, chats: Object.keys(chats).length });
});

const HTML ="<!DOCTYPE html>\n<html lang=\"ru\"><head>\n<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width,initial-scale=1,viewport-fit=cover\">\n<title>TFP Messenger</title>\n<style>\n:root{color-scheme:dark;--bg:#050506;--pn:#16161a;--pn2:#1f1f25;--ln:#26262d;--tx:#f3f3f6;--mu:#85858f;--ac:#6d5ef5}\n*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}html,body{height:100%;margin:0;overflow:hidden;background:var(--bg)}\nbody{color:var(--tx);font:15px/1.35 -apple-system,Segoe UI,Roboto,sans-serif}\nbutton,input,textarea{font:inherit;color:inherit}button{background:var(--ac);border:0;border-radius:14px;padding:10px 16px;cursor:pointer}\nbutton:active{transform:scale(.94)}button.g{background:var(--pn2)}button.t{background:none;color:#8f84ff;padding:8px 12px;font-size:18px}\ninput,textarea{background:transparent;border:0;outline:0;width:100%;resize:none}\n#app{height:100%;max-width:520px;margin:0 auto;position:relative;overflow:hidden;padding-top:env(safe-area-inset-top,0)}\n.pg{position:absolute;inset:0;overflow:auto;padding:14px 14px 110px}\n.scr{position:absolute;inset:0;background:var(--bg);display:flex;flex-direction:column;z-index:5}\n.scr.out{opacity:0;transform:translateX(40px);transition:.2s}\n.sh{padding:12px 14px;display:flex;align-items:center;gap:10px;font-weight:600;justify-content:space-between}\n.sh b{flex:1;text-align:center}.sh .back{font-size:24px;padding:10px 16px;min-width:52px}\n.sc{flex:1;overflow:auto;padding:0 14px 30px}\n.auth{max-width:340px;margin:12vh auto;padding:24px;background:var(--pn);border-radius:20px;display:flex;flex-direction:column;gap:10px;text-align:center}\n.auth input{background:var(--pn2);border-radius:12px;padding:11px 12px}.auth h1{margin:0 0 4px;font-size:22px}\n.err{color:#f66;min-height:18px;font-size:13px}.tabs{display:flex;gap:6px}.tabs button{flex:1;background:var(--pn2)}.tabs .on{background:var(--ac)}\n.card{background:var(--pn);border-radius:16px;margin-bottom:10px;overflow:hidden}\n.row{display:flex;align-items:center;gap:12px;padding:12px 14px;cursor:pointer}.row:hover{background:var(--pn2)}\n.row small{display:block;color:var(--mu);font-size:13px}.row .r{margin-left:auto;color:var(--mu)}\n.av{width:48px;height:48px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-weight:700;flex:none;background-size:cover!important;position:relative;font-size:19px;overflow:hidden}\n.big{width:104px;height:104px;font-size:40px}.dot{position:absolute;right:2px;bottom:2px;width:14px;height:14px;border-radius:50%;background:#3ddc6f;border:3px solid var(--bg)}\n.fr-pio{box-shadow:0 0 0 3px #3ea0ff}.fr-lens{box-shadow:0 0 0 3px #7e6bff}.fr-ember{box-shadow:0 0 0 3px #ff9a3c}.fr-laurel{box-shadow:0 0 0 4px #e7b94a}.fr-spark{box-shadow:0 0 0 3px #ffd84a}.fr-coal{box-shadow:0 0 0 3px #8a5a3a}\n.ban{height:150px;margin:-14px -14px 0;background-size:cover!important;background-position:center;position:relative;overflow:hidden}\n.ban video{position:absolute;inset:0;width:100%;height:100%;object-fit:cover}\n.ban:after{content:\"\";position:absolute;inset:0;background:linear-gradient(transparent 40%,var(--bg));z-index:1}\n.av:not(.big){overflow:visible}.av:not(.big) .dot{right:-1px;bottom:-1px;width:12px;height:12px;border-width:2px}\n.pc{text-align:center;margin-top:-52px;position:relative;z-index:2}.pc .av{margin:0 auto}.pc h2{margin:10px 0 2px;font-size:24px}.pc p{margin:0;color:var(--mu);font-size:13px}\n.stats{display:flex;gap:8px;margin-bottom:10px}.stats div{flex:1;background:var(--pn);border-radius:14px;padding:11px 4px;text-align:center;font-size:20px;font-weight:700}.stats small{display:block;font-size:11px;font-weight:400;color:var(--mu)}\n.nav{position:absolute;left:12px;right:12px;bottom:calc(12px + env(safe-area-inset-bottom,0));display:flex;gap:2px;padding:6px;border-radius:34px;background:#1c1c22ee;backdrop-filter:blur(16px);box-shadow:0 8px 28px #000a;z-index:3}\n.nav div{flex:1;text-align:center;padding:7px 0 5px;font-size:11px;color:var(--mu);border-radius:28px;cursor:pointer}.nav b{display:block;font-size:20px;font-weight:400}\n.nav .on{background:#6d5ef52e;color:#fff}\n.msgs{flex:1;overflow:auto;padding:10px 14px;display:flex;flex-direction:column;gap:4px;position:relative;z-index:1}\n.m{max-width:80%;padding:8px 12px;border-radius:18px 18px 18px 5px;background:var(--pn2);align-self:flex-start;word-break:break-word;position:relative}\n.m.o{background:var(--ac);align-self:flex-end;border-radius:18px 18px 5px 18px}\n.m .n{font-size:12px;font-weight:700;color:#a99fff}.m .tm{font-size:11px;color:#fff8;float:right;margin:4px 0 0 10px}\n.m img.ph{max-width:100%;border-radius:12px;margin:4px 0;display:block}\n.comp{display:flex;gap:6px;padding:10px;align-items:center;flex-wrap:wrap;position:relative;z-index:1}\n.comp input{background:var(--pn2);border-radius:22px;padding:11px 16px;flex:1;min-width:80px}\n.empty{margin:auto;color:var(--mu);padding:20px;text-align:center}\n.fld{padding:10px 14px;border-bottom:1px solid var(--ln)}.fld small{color:var(--mu);font-size:11px;display:block}\n.lab{color:var(--mu);font-size:12px;margin:14px 6px 6px;text-transform:uppercase}\n.toast{position:fixed;left:50%;bottom:110px;transform:translateX(-50%);background:#333;padding:10px 16px;border-radius:14px;z-index:9}\n.gr{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-bottom:10px}\n.gc{background:var(--pn);border-radius:16px;padding:10px 4px;text-align:center;cursor:pointer}.gc small{display:block;color:var(--mu);font-size:12px}[class^=ga]{display:inline-block}.gc>div:first-child{font-size:30px}.m [class^=ga]{font-size:46px}.ga0{animation:bob 2s ease-in-out infinite}.ga1{animation:spin 4s linear infinite}.ga2{animation:pulse 1.4s ease-in-out infinite}.ga3{animation:shake 1.8s ease-in-out infinite}.ga4{animation:flt 3s ease-in-out infinite}.ga5{animation:flip 3s ease-in-out infinite}.ga6{animation:glow2 2s ease-in-out infinite}.ga7{animation:swing 2.2s ease-in-out infinite}@keyframes bob{50%{transform:translateY(-6px) rotate(4deg)}}@keyframes spin{to{transform:rotate(360deg)}}@keyframes pulse{50%{transform:scale(1.25)}}@keyframes shake{20%{transform:rotate(-12deg)}40%{transform:rotate(12deg)}60%{transform:rotate(-8deg)}80%{transform:rotate(8deg)}}@keyframes flt{50%{transform:translateY(-8px) scale(1.08)}}@keyframes flip{50%{transform:rotateY(180deg)}}@keyframes glow2{50%{transform:scale(1.12);filter:drop-shadow(0 0 8px #ffd86b)}}@keyframes swing{50%{transform:rotate(14deg) translateY(-3px)}}\n.ck{display:inline-block;width:15px;height:15px;border-radius:50%;background:var(--ac);color:#fff;font-size:10px;line-height:15px;text-align:center;margin-left:5px}\n.reply-q{background:rgba(0,0,0,.25);border-left:3px solid var(--ac);padding:4px 8px;margin-bottom:4px;border-radius:0 8px 8px 0;font-size:12px;color:#ccc}\n.reacs{display:flex;flex-wrap:wrap;gap:4px;margin-top:4px}\n.reac{background:rgba(255,255,255,.08);border-radius:12px;padding:2px 7px;font-size:13px;cursor:pointer}.reac.on{background:rgba(109,94,245,.35)}\n.m-act{display:none;position:absolute;top:-8px;right:4px;gap:2px;background:var(--pn);border-radius:10px;padding:2px}\n.m:hover .m-act,.m.show-act .m-act{display:flex}\n.m-act button{background:none;border:0;padding:4px 6px;font-size:14px;cursor:pointer}\n.mention{color:#8f84ff;font-weight:600}\n.status-row{display:flex;gap:12px;overflow-x:auto;padding:10px 0 14px}\n.st-item{flex:none;width:72px;text-align:center;cursor:pointer}\n.st-ring{width:64px;height:64px;border-radius:50%;padding:3px;background:linear-gradient(135deg,#6d5ef5,#ff6b9d,#ffd84a);margin:0 auto 4px}\n.st-ring .av{width:100%;height:100%;border:2px solid var(--bg)}\n.st-item small{font-size:11px;color:var(--mu);display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}\n.st-view{position:fixed;inset:0;background:#000;z-index:20;display:flex;flex-direction:column}\n.st-view img,.st-view video{flex:1;object-fit:contain;width:100%}\n.st-top{padding:14px;display:flex;align-items:center;gap:10px}\n.wallpaper-bg{position:absolute;inset:0;background-size:cover;background-position:center;opacity:.25;pointer-events:none;z-index:0}\n.chat-wrap{position:relative;flex:1;display:flex;flex-direction:column;overflow:hidden}\n.join-btn{margin:20px auto;display:block}\n.seg{display:flex;background:var(--pn);border-radius:12px;padding:3px;margin:10px 0}\n.seg div{flex:1;text-align:center;padding:8px;border-radius:10px;cursor:pointer}.seg .on{background:#2c2c34}\n.chk{display:flex;align-items:center;gap:10px;padding:10px 14px;cursor:pointer}\n.chk input{width:18px;height:18px}\n\n/* TFP updates */\n.earliest{color:#e8bd55;font-size:12px;font-weight:700;margin-top:3px;letter-spacing:.3px}\n.m.gift-message{align-self:center;text-align:center;background:transparent!important;max-width:92%;box-shadow:none;padding:8px 16px}\n.m.gift-message .gb{background:linear-gradient(145deg,#26202f,#17171d);border:1px solid #8d6cbd66;border-radius:20px;padding:14px 24px;min-width:180px}\n.m.gift-message .gb div:first-child{font-size:64px}\n.profile-tools{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin:10px 0}\n.profile-tools button{font-size:12px;padding:10px 6px}\n@keyframes chatEnter{from{opacity:0;transform:translateX(24px)}to{opacity:1;transform:translateX(0)}}\n.scr{animation:chatEnter .42s cubic-bezier(.18,.72,.2,1)}\n</style>\n</head><body><div id=\"app\"></div>\n<script>\nconst E=(t,c,x)=>{const e=document.createElement(t);if(c)e.className=c;if(x!=null)e.textContent=x;return e};\nconst $a=document.getElementById(\"app\");\nlet ws,me=null,token=null,users={},chats={},tab=\"servers\",pg,nav,replyTo=null;\nconst COL=[\"#e17076\",\"#7bc862\",\"#e5ca77\",\"#65aadd\",\"#a695e7\",\"#ee7aae\",\"#6ec9cb\",\"#faa774\"];\nconst col=s=>COL[[...s].reduce((a,c)=>a+c.charCodeAt(0),0)%8];\nconst okImg=v=>typeof v===\"string\"&&v.startsWith(\"data:image\");\nconst okVid=v=>typeof v===\"string\"&&v.startsWith(\"data:video\");\nconst ls={g:k=>{try{return localStorage.getItem(k)}catch(e){return null}},s:(k,v)=>{try{localStorage.setItem(k,v)}catch(e){}},d:k=>{try{localStorage.removeItem(k)}catch(e){}}};\nconst toast=t=>{const d=E(\"div\",\"toast\",t);document.body.append(d);setTimeout(()=>d.remove(),2400)};\nconst dn=u=>(users[u]&&users[u].display)||u;\nconst canonical=u=>Object.keys(users).find(k=>k===u||(users[k]?.usernames||[]).includes(u))||u;\nconst OWNER=\"tfp\";\nconst GIFTS=\"🧸 Мишка 15,💝 Сердце 15,🌹 Роза 25,🎂 Торт 50,💐 Букет 50,🚀 Ракета 50,🏆 Кубок 100,💍 Кольцо 100,💎 Алмаз 100,🎈 Шарик 10,🔥 Огонь 20,🥳 Праздник 20,🍩 Пончик 20,🎁 Сюрприз 25,🍀 Клевер 25,⭐ Звезда 30,🐸 Лягушка 30,🍕 Пицца 30,🍔 Бургер 30,⚡ Молния 35,🐱 Кот 40,🐶 Пёс 40,🌸 Сакура 40,💣 Бомба 45,🧿 Оберег 45,🍾 Шампанское 50,🎄 Ёлка 50,🎃 Тыква 50,👻 Привидение 55,💀 Череп 55,🌈 Радуга 60,⚽ Мяч 60,🦋 Бабочка 65,🌙 Луна 70,☀️ Солнце 70,🐧 Пингвин 75,🦊 Лиса 75,🎮 Геймпад 80,🎆 Салют 85,🎸 Гитара 90,🪄 Палочка 95,🤖 Робот 120,👽 Пришелец 120,🔮 Шар 140,🦄 Единорог 150,🛸 НЛО 180,🐉 Дракон 200,👑 Корона 250,🏎️ Гонка 300,💰 Мешок 500,🍦 Мороженое 15,🍎 Яблоко 10,🥥 Кокос 20,🍇 Виноград 25,🍓 Клубника 20,🍒 Вишня 18,🍋 Лимон 12,🍌 Банан 15,🍉 Арбуз 30,🥝 Киви 22,🥑 Авокадо 28,🌶️ Перец 18,🍄 Гриб 25,🥐 Круассан 22,🧀 Сыр 20,🥩 Стейк 45,🍣 Суши 55,🧁 Кекс 25,🎯 Мишень 40,🛡️ Щит 60,⚔️ Меч 70,🔑 Ключ 35,🧭 Компас 40,🗺️ Карта 45,🏝️ Остров 80,🌋 Вулкан 90,🌊 Волна 50,❄️ Снежинка 30,🌪️ Торнадо 70,🎭 Маска 45,🎪 Цирк 60,🎨 Палитра 40,🎹 Пианино 85,🥁 Барабан 50,🎺 Труба 55,🎻 Скрипка 80,🎤 Микрофон 45,🎧 Наушники 50,📷 Камера 60,📱 Телефон 70,💻 Ноутбук 100,⌚ Часы 80,🕶️ Очки 35,🧢 Кепка 25,👟 Кроссовки 40,👗 Платье 50,🎩 Цилиндр 60\".split(\",\").map((s,i)=>{const p=s.trim().split(\" \");return[p[0],p[1],+p[2],i%8]});const GA={};GIFTS.forEach(g=>GA[g[0]]=g[3]);const gd=e=>{const d=E(\"div\",\"ga\"+(GA[e]??0),e);d.style.animationDelay=(-Math.random()*2)+\"s\";return d};\nfunction online(u){const d=users[u];if(!d||d.status===\"off\"||d.hideOnline)return false;return !!d.online}\nfunction lastSeen(u){const d=users[u];if(!d)return \"\";if(d.hideOnline||d.status===\"off\"||!d.seen)return \"был(а) недавно\";const s=Math.floor((Date.now()-d.seen)/1000);if(s<60)return \"был(а) только что\";if(s<3600)return \"был(а) \"+Math.floor(s/60)+\" мин назад\";const dt=new Date(d.seen),now=new Date(),hm=dt.toLocaleTimeString(\"ru\",{hour:\"2-digit\",minute:\"2-digit\"});if(dt.toDateString()===now.toDateString())return \"был(а) сегодня в \"+hm;if(dt.toDateString()===new Date(now-864e5).toDateString())return \"был(а) вчера в \"+hm;return \"был(а) \"+dt.toLocaleDateString(\"ru\")}\nfunction isBlocked(a,b){return((users[a]||{}).blacklist||[]).includes(b)}\nfunction av(u,cls){const d=users[u]||{};const a=E(\"div\",\"av \"+(cls||\"\")+\" fr-\"+(d.frame||\"none\"),okImg(d.photo)?\"\":(d.display||u)[0].toUpperCase());a.style.background=okImg(d.photo)?'url(\"'+d.photo+'\") center/cover':col(u);if(cls!==\"big\"&&online(u))a.append(E(\"div\",\"dot\"));return a}\nfunction push(build){const p=E(\"div\",\"scr\");p.close=()=>{p.classList.add(\"out\");setTimeout(()=>p.remove(),250)};build(p);$a.append(p);return p}\nfunction hdr(p,t,l,r){const h=E(\"div\",\"sh\");const a=E(\"button\",\"t back\",l[0]);a.onclick=l[1];const b=E(\"b\",null,t);const c=E(\"button\",\"t\",r?r[0]:\"\");if(r)c.onclick=r[1];h.append(a,b,c);p.append(h)}\nfunction nmE(t,u){const e=E(t,null,dn(u));if((users[u]||{}).verified)e.append(E(\"span\",\"ck\",\"✓\"));return e}\nfunction ids(){return Object.keys(users)}\nfunction send(t,d){if(ws&&ws.readyState===1)ws.send(JSON.stringify({t,d}))}\nfunction pickFile(accept,cb,max){max=max||2.5e6;const f=E(\"input\");f.type=\"file\";f.accept=accept;f.style.cssText=\"position:fixed;left:-999px\";document.body.append(f);f.onchange=()=>{const file=f.files[0];if(!file){f.remove();return}if(file.size>max){toast(\"Файл слишком большой, максимум \"+Math.round(max/1e6)+\" МБ\");f.remove();return}const r=new FileReader();r.onload=()=>{cb(r.result,file.type);f.remove()};r.readAsDataURL(file)};f.click()}\nfunction mkVid(src){const v=document.createElement(\"video\");v.muted=true;v.defaultMuted=true;v.loop=true;v.autoplay=true;v.playsInline=true;v.setAttribute(\"muted\",\"\");v.setAttribute(\"playsinline\",\"\");v.setAttribute(\"webkit-playsinline\",\"\");v.preload=\"auto\";v.src=src;const go=()=>{const r=v.play();if(r&&r.catch)r.catch(()=>{})};v.oncanplay=go;const kick=()=>{go();document.removeEventListener(\"click\",kick);document.removeEventListener(\"touchstart\",kick)};document.addEventListener(\"click\",kick);document.addEventListener(\"touchstart\",kick);return v}\nfunction pickImg(cb){pickFile(\"image/*\",cb)}\nfunction pickVid(cb){pickFile(\"video/*\",cb,6e6)}\n\nfunction connect(){\n  const proto=location.protocol===\"https:\"?\"wss\":\"ws\";\n  ws=new WebSocket(proto+\"://\"+location.host);\n  ws.onopen=()=>{const t=ls.g(\"tfp_token\");if(t)send(\"resume\",{token:t});else authView()};\n  ws.onmessage=ev=>{\n    const {t,d}=JSON.parse(ev.data);\n    if(t===\"err\")toast(d);\n    if(t===\"needAuth\"){ls.d(\"tfp_token\");authView()}\n    if(t===\"auth\"){token=d.token;me=d.user.name;ls.s(\"tfp_token\",token);users[me]=d.user;start();send(\"sync\",{});send(\"vis\",{v:!document.hidden})}\n    if(t===\"sync\"){users=d.users||{};chats=d.chats||{};if(!chats.general)chats.general={meta:{id:\"general\",type:\"server\",title:\"Общий сервер\",members:[]},messages:[]};draw()}\n    if(t===\"user\"){users[d.name]=d;draw();if(window._ru)window._ru()}if(t===\"pres\"){const pu=users[d.name];if(pu){pu.online=d.online;pu.seen=d.seen;draw();if(window._ru)window._ru()}}\n    if(t===\"chatMeta\"){if(!chats[d.id])chats[d.id]={meta:d,messages:[]};else chats[d.id].meta=d;draw()}\n    if(t===\"chatDeleted\"){delete chats[d.id];draw()}\n    if(t===\"msg\"){if(!chats[d.cid])chats[d.cid]={meta:{id:d.cid},messages:[]};if(!chats[d.cid].messages.find(m=>m.id===d.msg.id))chats[d.cid].messages.push(d.msg);if(window._chatCid===d.cid&&window._renderMsgs)window._renderMsgs()}\n    if(t===\"react\"){const c=chats[d.cid];if(!c)return;const m=c.messages.find(x=>x.id===d.mid);if(m){m.reactions=d.reactions;if(window._chatCid===d.cid&&window._renderMsgs)window._renderMsgs()}}\n  };\n  ws.onclose=()=>{if(me){toast(\"Связь потеряна. Переподключаемся…\")}setTimeout(connect,1800)};\n  if(!window._vl){window._vl=1;document.addEventListener(\"visibilitychange\",()=>send(\"vis\",{v:!document.hidden}));setInterval(()=>{if(window._ru)window._ru()},30000)}\n}\n\nfunction authView(msg){\n  $a.replaceChildren();me=null;let mode=\"in\";\n  const b=E(\"div\",\"auth\"),tb=E(\"div\",\"tabs\");\n  const bi=E(\"button\",\"on\",\"Вход\"),br=E(\"button\",null,\"Регистрация\");\n  const u=E(\"input\"),p=E(\"input\"),er=E(\"div\",\"err\",msg||\"\"),go=E(\"button\",null,\"Войти\");\n  u.placeholder=\"Юзернейм\";u.autocapitalize=\"none\";p.placeholder=\"Пароль\";p.type=\"password\";\n  const set=m=>{mode=m;bi.className=m===\"in\"?\"on\":\"\";br.className=m===\"up\"?\"on\":\"\";go.textContent=m===\"in\"?\"Войти\":\"Создать аккаунт\"};\n  bi.onclick=()=>set(\"in\");br.onclick=()=>set(\"up\");\n  go.onclick=()=>{const n=u.value.trim().replace(/^@/,\"\").toLowerCase();if(!n||!p.value)return er.textContent=\"Заполните поля\";go.disabled=true;er.textContent=\"\";send(mode===\"up\"?\"register\":\"login\",{user:n,pass:p.value});setTimeout(()=>go.disabled=false,1500)};\n  tb.append(bi,br);b.append(E(\"h1\",null,\"TFP\"),tb,u,p,er,go);$a.append(b);\n}\nfunction start(){$a.replaceChildren();pg=E(\"div\");$a.append(pg);buildNav();draw()}\nfunction out(){ls.d(\"tfp_token\");me=null;token=null;authView()}\nfunction buildNav(){\n  nav=E(\"div\",\"nav\");\n  [[\"servers\",\"▦\",\"Серверы\"],[\"chats\",\"💬\",\"Чаты\"],[\"now\",\"⚡\",\"Сейчас\"],[\"status\",\"⭕\",\"Статусы\"],[\"me\",\"👤\",\"Вы\"]].forEach(t=>{\n    const d=E(\"div\",tab===t[0]?\"on\":\"\");d.append(E(\"b\",null,t[1]),E(\"span\",null,t[2]));\n    d.onclick=()=>{tab=t[0];[...nav.children].forEach(x=>x.classList.toggle(\"on\",x===d));pg.dataset.k=\"\";draw()};nav.append(d);\n  });$a.append(nav);\n}\n\nfunction draw(){\n  if(!pg||!me)return;\n  const st=pg.firstChild?pg.scrollTop:0,fresh=pg.dataset.k!==tab;pg.dataset.k=tab;\n  const n=E(\"div\",\"pg\");n.dataset.k=tab;\n  if(tab===\"servers\"){\n    const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Серверы\"));const a=E(\"button\",\"g\",\"＋\");a.onclick=()=>createServer();h.append(a);n.append(h);\n    const row=(id,title,sub,joined)=>{const c=E(\"div\",\"card row\");const i=E(\"div\",\"av\",\"▦\");i.style.background=col(id);const w=E(\"div\");w.append(E(\"b\",null,title),E(\"small\",null,sub));c.append(i,w);c.onclick=()=>{if(id!==\"general\"&&!joined){joinPrompt(id,title);return}chatView(id,title)};n.append(c)};\n    const gen=chats.general||{meta:{members:[]}};row(\"general\",\"Общий сервер\",ids().length+\" участников · в сети: \"+ids().filter(x=>online(x)).length,true);\n    Object.keys(chats).forEach(k=>{if(k===\"general\")return;const m=chats[k].meta;if(m.type!==\"server\")return;const joined=(m.members||[]).includes(me);row(k,m.title,\"@\"+m.owner+(joined?\"\":\" · вступить\"),joined)});\n  } else if(tab===\"chats\"){\n    const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Чаты\"));const add=E(\"button\",\"g\",\"＋\");add.title=\"Группа\";add.onclick=()=>createGroup();const sr=E(\"button\",\"t\",\"🔍\");sr.onclick=searchUser;h.append(add,sr);n.append(h);\n    Object.keys(chats).forEach(k=>{const m=chats[k].meta;if(m.type!==\"group\"||!(m.members||[]).includes(me))return;const c=E(\"div\",\"card row\");const i=E(\"div\",\"av\",\"👥\");i.style.background=col(k);const w=E(\"div\");w.append(E(\"b\",null,m.title),E(\"small\",null,(m.members||[]).length+\" участников\"));c.append(i,w);c.onclick=()=>chatView(k,m.title);n.append(c)});\n    n.append(E(\"div\",\"lab\",\"Люди\"));\n    const list=ids().filter(u=>u!==me&&!isBlocked(me,u)&&!isBlocked(u,me)).sort((a,b)=>(online(b)-online(a))||(a<b?-1:1));\n    if(!list.length)n.append(E(\"div\",\"empty\",\"Найдите людей через 🔍\"));\n    list.forEach(u=>{const c=E(\"div\",\"card row\");const w=E(\"div\");w.append(nmE(\"b\",u),(()=>{const o=online(u),sm=E(\"small\",null,o?\"В сети\":(lastSeen(u)||\"@\"+u));if(o)sm.style.color=\"#3ddc6f\";return sm})());c.append(av(u),w);c.onclick=()=>chatView(null,dn(u),u);n.append(c)});\n  } else if(tab===\"now\"){const list=ids().filter(u=>u!==me&&online(u)&&!isBlocked(me,u)&&!isBlocked(u,me)).sort();const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Сейчас в сети · \"+list.length));n.append(h);if(!list.length)n.append(E(\"div\",\"empty\",\"Сейчас никого нет в сети\"));list.forEach(u=>{const c=E(\"div\",\"card row\");const w=E(\"div\");const sm=E(\"small\",null,\"В сети\");sm.style.color=\"#3ddc6f\";w.append(nmE(\"b\",u),sm);c.append(av(u),w);c.onclick=()=>chatView(null,dn(u),u);n.append(c)})} else if(tab===\"status\") statusView(n);\n  else meView(n);\n  pg.replaceWith(n);pg=n;pg.scrollTop=fresh?0:st;\n}\n\nfunction joinPrompt(id,title){push(p=>{hdr(p,title,[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");s.append(E(\"div\",\"empty\",\"Вступите на сервер, чтобы читать и писать.\"));const btn=E(\"button\",null,\"Вступить\");btn.className=\"join-btn\";btn.onclick=()=>{send(\"joinServer\",{id});p.close();toast(\"Вы вступили\");setTimeout(()=>chatView(id,title),300)};s.append(btn);p.append(s)})}\n\nfunction createGroup(){push(p=>{hdr(p,\"Новая группа\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const title=E(\"input\");title.placeholder=\"Название группы\";const box=E(\"div\",\"card fld\");box.append(E(\"small\",null,\"Название\"),title);s.append(box);s.append(E(\"div\",\"lab\",\"Участники\"));const selected=new Set();const list=E(\"div\",\"card\");ids().filter(u=>u!==me).sort().forEach(u=>{const row=E(\"div\",\"chk\");const cb=E(\"input\");cb.type=\"checkbox\";cb.onchange=()=>{if(cb.checked)selected.add(u);else selected.delete(u)};row.append(cb,av(u),E(\"span\",null,dn(u)));list.append(row)});s.append(list);const go=E(\"button\",null,\"Создать\");go.style.width=\"100%\";go.style.marginTop=\"12px\";go.onclick=()=>{if(!title.value.trim())return toast(\"Введите название\");send(\"createGroup\",{title:title.value.trim(),members:[...selected]});p.close();toast(\"Группа создана\")};s.append(go);p.append(s)})}\n\nfunction groupSettings(cid){const meta=chats[cid]?.meta;if(!meta||meta.type!==\"group\")return;const isOwner=meta.owner===me;push(p=>{hdr(p,\"Группа\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");s.append(E(\"div\",\"lab\",meta.title));s.append(E(\"div\",\"empty\",(meta.members||[]).length+\" участников · @\"+meta.owner));if(isOwner){const ren=E(\"button\",\"g\",\"Переименовать\");ren.style.cssText=\"width:100%;margin-bottom:8px\";ren.onclick=()=>{const t=prompt(\"Новое название\",meta.title);if(t&&t.trim()){send(\"updateGroup\",{id:cid,title:t.trim()});p.close();toast(\"Готово\")}};s.append(ren);const add=E(\"button\",\"g\",\"Участники\");add.style.cssText=\"width:100%;margin-bottom:8px\";add.onclick=()=>editGroupMembers(cid);s.append(add);const del=E(\"button\",\"g\",\"🗑 Удалить группу\");del.style.cssText=\"width:100%;margin-bottom:8px;color:#f66\";del.onclick=()=>{if(confirm(\"Удалить группу?\")){send(\"deleteGroup\",{id:cid});p.close();toast(\"Удалено\")}};s.append(del)}else{const leave=E(\"button\",\"g\",\"Выйти\");leave.style.width=\"100%\";leave.onclick=()=>{send(\"leaveGroup\",{id:cid});p.close();toast(\"Вы вышли\")};s.append(leave)}s.append(E(\"div\",\"lab\",\"Участники\"));(meta.members||[]).forEach(u=>{const r=E(\"div\",\"card row\");r.append(av(u),E(\"span\",null,dn(u)+(u===meta.owner?\" · владелец\":\"\")));r.onclick=()=>profileView(u);s.append(r)});p.append(s)})}\n\nfunction editGroupMembers(cid){const meta=chats[cid]?.meta;if(!meta)return;const selected=new Set(meta.members||[]);push(p=>{hdr(p,\"Участники\",[\"‹\",()=>p.close()],[\"✓\",()=>{send(\"updateGroup\",{id:cid,members:[...selected]});p.close();toast(\"Сохранено\")}]);const s=E(\"div\",\"sc\");const list=E(\"div\",\"card\");ids().filter(u=>u!==me).sort().forEach(u=>{const row=E(\"div\",\"chk\");const cb=E(\"input\");cb.type=\"checkbox\";cb.checked=selected.has(u);cb.onchange=()=>{if(cb.checked)selected.add(u);else selected.delete(u)};row.append(cb,av(u),E(\"span\",null,dn(u)));list.append(row)});s.append(list);p.append(s)})}\n\nfunction statusView(n){const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Статусы\"));n.append(h);const mine=E(\"div\",\"card row\");const myAv=av(me);if(users[me]?.statusMedia)myAv.style.boxShadow=\"0 0 0 3px #6d5ef5\";const mw=E(\"div\");mw.append(E(\"b\",null,\"Мой статус\"),E(\"small\",null,users[me]?.statusMedia?\"Открыть\":\"Добавить фото/видео\"));mine.append(myAv,mw);mine.onclick=()=>{if(users[me]?.statusMedia)viewStatus(me);else addStatus()};n.append(mine);const acts=E(\"div\");acts.style.cssText=\"display:flex;gap:8px;padding:0 0 10px\";const b1=E(\"button\",\"g\",\"📷 Фото\");b1.onclick=()=>addStatus(\"image\");const b2=E(\"button\",\"g\",\"🎬 Видео\");b2.onclick=()=>addStatus(\"video\");acts.append(b1,b2);n.append(acts);n.append(E(\"div\",\"lab\",\"Контакты\"));const contacts=ids().filter(u=>u!==me&&users[u]?.statusMedia&&!isBlocked(me,u));if(!contacts.length)n.append(E(\"div\",\"empty\",\"Нет статусов\"));const row=E(\"div\",\"status-row\");contacts.forEach(u=>{const item=E(\"div\",\"st-item\");const ring=E(\"div\",\"st-ring\");ring.append(av(u));item.append(ring,E(\"small\",null,dn(u)));item.onclick=()=>viewStatus(u);row.append(item)});n.append(row)}\nfunction addStatus(type){pickFile(type===\"video\"?\"video/*\":\"image/*\",(data,mime)=>{send(\"upd\",{statusMedia:{type:mime.startsWith(\"video\")?\"video\":\"image\",url:data,ts:Date.now()}});toast(\"Опубликовано\")})}\nfunction viewStatus(u){const sm=users[u]?.statusMedia;if(!sm)return;const v=E(\"div\",\"st-view\");const top=E(\"div\",\"st-top\");top.append(av(u),E(\"b\",null,dn(u)));const close=E(\"button\",\"t\",\"✕\");close.style.marginLeft=\"auto\";close.onclick=()=>v.remove();top.append(close);v.append(top);if(sm.type===\"video\"){const vid=E(\"video\");vid.src=sm.url;vid.autoplay=true;vid.controls=true;vid.playsInline=true;v.append(vid)}else{const img=E(\"img\");img.src=sm.url;v.append(img)}if(u===me){const del=E(\"button\",\"g\",\"Удалить\");del.style.margin=\"14px\";del.onclick=()=>{send(\"upd\",{statusMedia:null});v.remove();toast(\"Удалено\")};v.append(del)}document.body.append(v)}\n\nfunction meView(n){const d=users[me]||{};const b=E(\"div\",\"ban\");if(d.bannerType===\"video\"&&okVid(d.banner)){b.append(mkVid(d.banner))}else if(okImg(d.banner))b.style.background='url(\"'+d.banner+'\") center/cover';else b.style.background=\"linear-gradient(135deg,\"+col(me)+\"88,#111)\";const e=E(\"button\",\"g\",\"✎\");e.style.cssText=\"position:absolute;right:14px;top:14px;z-index:3;padding:8px 12px\";e.onclick=editView;b.append(e);const pc=E(\"div\",\"pc\");const a=av(me,\"big\");if(online(me))a.append(E(\"div\",\"dot\"));pc.append(a,nmE(\"h2\",me));if(d.earliest&&d.earliest<=100)pc.append(E(\"div\",\"earliest\",\"earliest #\"+d.earliest));pc.append(E(\"p\",null,\"@\"+me+\" · \"+(d.bio||\"\")));n.append(b,pc);const st=E(\"div\",\"stats\");st.style.marginTop=\"14px\";[[ids().length-1,\"Контакты\"],[Object.values(chats).filter(c=>c.meta&&c.meta.type===\"server\").length,\"Серверы\"],[\"⚡ \"+(d.hype||0),\"Хайп\"]].forEach(x=>{const c=E(\"div\",null,String(x[0]));c.append(E(\"small\",null,x[1]));if(x[1]===\"Хайп\")c.style.color=\"#ffa43a\";st.append(c)});n.append(st);const card=E(\"div\",\"card\");const row=(icon,t,v,fn)=>{const r=E(\"div\",\"row\");r.append(E(\"span\",null,icon+\" \"+t),E(\"span\",\"r\",v));r.onclick=fn;card.append(r)};const SL={on:\"В сети\",dnd:\"Не беспокоить\",off:\"Невидимка\"};row(\"🟢\",\"Статус\",SL[d.status||\"on\"],()=>{const o=[\"on\",\"dnd\",\"off\"];send(\"upd\",{status:o[(o.indexOf(d.status||\"on\")+1)%3]})});row(\"🪙\",\"Баланс\",(d.fk||0)+\" ФК\",()=>giftView(null));row(\"🎁\",\"Подарки\",(d.inv||[]).length+\"\",()=>giftView(null));row(\"🎨\",\"Стикеры\",(d.stickers||[]).length+\"\",stickersView);row(\"🖼\",\"Обои\",d.wallpaper?\"Есть\":\"Нет\",wallpaperView);row(\"📱\",\"Виртуальные номера\",(d.virtualNumbers||[]).length+\"/3\",()=>{const v=prompt(\"Введите любой номер (до 3 номеров, 100 ФК за номер)\");if(v)send(\"buyVirtualNumber\",{number:v})});row(\"✦\",\"Дополнительный юзернейм\",(d.usernames||[me]).length+\"\",()=>{const v=prompt(\"Новый юзернейм — 300 ФК\");if(v)send(\"buyUsername\",{username:v})});row(\"💠\",\"Карточки\",(d.cards||0)+\" · сапфиров: \"+(d.sapphires||0),()=>{const v=prompt(\"Сколько ФК обменять? 100 ФК = 0.25 сапфира\");if(v)send(\"convertSapphires\",{fk:+v})});row(\"🔒\",\"Приватность\",\"ЧС\",privacyView);if(me===OWNER)row(\"🛠\",\"Админ\",\"›\",adminView);n.append(card);const c2=E(\"div\",\"card\");const r3=E(\"div\",\"row\");r3.append(E(\"span\",null,\"🚪 Выйти\"));r3.onclick=out;c2.append(r3);n.append(c2)}\n\nfunction wallpaperView(){push(p=>{hdr(p,\"Обои\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const btn=E(\"button\",null,\"Выбрать фото\");btn.style.width=\"100%\";btn.style.marginBottom=\"8px\";btn.onclick=()=>pickImg(data=>{send(\"upd\",{wallpaper:data});toast(\"Готово\");p.close()});const clr=E(\"button\",\"g\",\"Убрать\");clr.style.width=\"100%\";clr.onclick=()=>{send(\"upd\",{wallpaper:null});toast(\"Убрано\");p.close()};s.append(btn,clr);p.append(s)})}\nfunction stickersView(){push(p=>{hdr(p,\"Стикеры\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const add=E(\"button\",null,\"📷 Новый стикер\");add.style.width=\"100%\";add.style.marginBottom=\"12px\";add.onclick=()=>pickImg(data=>{send(\"upd\",{stickers:[...(users[me].stickers||[]),{id:Date.now().toString(36),url:data}]});toast(\"Создан\");setTimeout(()=>{p.close();stickersView()},300)});s.append(add);const list=users[me].stickers||[];if(!list.length)s.append(E(\"div\",\"empty\",\"Пока нет\"));const g=E(\"div\",\"gr\");list.forEach((st,i)=>{const c=E(\"div\",\"gc\");const img=E(\"img\");img.src=st.url;img.style.cssText=\"width:54px;height:54px;object-fit:cover;border-radius:8px\";c.append(img,E(\"small\",null,\"Удалить\"));c.onclick=()=>{send(\"upd\",{stickers:list.filter((_,j)=>j!==i)});toast(\"Удалён\");setTimeout(()=>{p.close();stickersView()},300)};g.append(c)});s.append(g);p.append(s)})}\nfunction privacyView(){push(p=>{hdr(p,\"Приватность\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const d=users[me]||{};const hideCard=E(\"div\",\"card\");const hideRow=E(\"div\",\"row\");hideRow.append(E(\"span\",null,\"Скрыть онлайн\"),E(\"span\",\"r\",d.hideOnline?\"Вкл\":\"Выкл\"));hideRow.onclick=()=>{send(\"upd\",{hideOnline:!d.hideOnline});setTimeout(()=>{p.close();privacyView()},200)};hideCard.append(hideRow);s.append(E(\"div\",\"lab\",\"Статус\"),hideCard);s.append(E(\"div\",\"lab\",\"Чёрный список\"));const bl=d.blacklist||[];if(!bl.length)s.append(E(\"div\",\"empty\",\"Пусто\"));else{const list=E(\"div\",\"card\");bl.forEach(u=>{const item=E(\"div\",\"row\");item.append(av(u),E(\"span\",null,\"@\"+u));const rm=E(\"span\",\"r\",\"✕\");rm.style.color=\"#f66\";rm.onclick=e=>{e.stopPropagation();send(\"upd\",{blacklist:bl.filter(x=>x!==u)});setTimeout(()=>{p.close();privacyView()},200)};item.append(rm);list.append(item)});s.append(list)}p.append(s)})}\n\nfunction editView(){const d=users[me]||{};const dr={display:d.display||me,bio:d.bio||\"\",photo:d.photo,banner:d.banner,bannerType:d.bannerType||\"color\"};push(p=>{hdr(p,\"Профиль\",[\"‹\",()=>p.close()],[\"✓\",()=>{send(\"upd\",{display:dr.display.trim().slice(0,64)||me,bio:dr.bio.slice(0,140),photo:dr.photo,banner:dr.banner,bannerType:dr.bannerType});p.close();toast(\"Сохранено\")}]);const s=E(\"div\",\"sc\");s.append(E(\"div\",\"lab\",\"Баннер — тип\"));const seg=E(\"div\",\"seg\");[[\"color\",\"Цвет\"],[\"image\",\"Фото\"],[\"video\",\"Видео\"]].forEach((x,i)=>{const t=E(\"div\",dr.bannerType===x[0]?\"on\":\"\",x[1]);t.onclick=()=>{dr.bannerType=x[0];if(x[0]===\"color\")dr.banner=null;[...seg.children].forEach(c=>c.classList.toggle(\"on\",c===t))};seg.append(t)});s.append(seg);const bb=E(\"button\",\"g\",\"📷 Фото-баннер\");bb.style.cssText=\"width:100%;margin-bottom:6px\";bb.onclick=()=>pickImg(data=>{dr.banner=data;dr.bannerType=\"image\";toast(\"Фото\");[...seg.children].forEach((c,i)=>c.classList.toggle(\"on\",i===1))});const bv=E(\"button\",\"g\",\"🎬 Видео-баннер\");bv.style.cssText=\"width:100%;margin-bottom:10px\";bv.onclick=()=>pickVid(data=>{dr.banner=data;dr.bannerType=\"video\";toast(\"Видео\");[...seg.children].forEach((c,i)=>c.classList.toggle(\"on\",i===2))});s.append(bb,bv);s.append(E(\"div\",\"lab\",\"Аватарка\"));const ab=E(\"button\",\"g\",\"Новая аватарка\");ab.style.cssText=\"width:100%;margin-bottom:10px\";ab.onclick=()=>pickImg(data=>{dr.photo=data;toast(\"Ок\")});s.append(ab);const fl=(l,k)=>{const w=E(\"div\",\"fld\");w.append(E(\"small\",null,l));const i=E(k===\"bio\"?\"textarea\":\"input\");i.value=dr[k]||\"\";if(k===\"bio\")i.rows=3;i.oninput=()=>dr[k]=i.value;w.append(i);return w};const c=E(\"div\",\"card\");c.append(fl(\"Имя\",\"display\"),fl(\"О себе\",\"bio\"));s.append(c);p.append(s)})}\n\nfunction chatView(cid,title,toUser){\n  if(toUser)cid=[me,toUser].sort().join(\"_\");\n  if(cid&&cid!==\"general\"&&chats[cid]?.meta?.type===\"server\"&&!(chats[cid].meta.members||[]).includes(me)){joinPrompt(cid,title);return}\n  if(cid&&chats[cid]?.meta?.type===\"group\"&&!(chats[cid].meta.members||[]).includes(me)){toast(\"Вы не в группе\");return}\n  push(p=>{\n    const isGroup=chats[cid]?.meta?.type===\"group\";\n    hdr(p,title,[\"‹\",()=>{window._chatCid=null;window._renderMsgs=null;window._ru=null;p.close()}],isGroup?[\"⚙\",()=>groupSettings(cid)]:null);const hb=p.querySelector(\".sh b\");if(toUser&&hb){const sub=E(\"small\",null,\"\");sub.style.cssText=\"display:block;font-weight:400;font-size:12px;color:var(--mu)\";hb.append(sub);const ps=()=>{const o=online(toUser);sub.textContent=o?\"в сети\":lastSeen(toUser);sub.style.color=o?\"#3ddc6f\":\"var(--mu)\"};ps();window._ru=ps}\n    const wrap=E(\"div\",\"chat-wrap\");const wp=users[me]?.wallpaper;if(okImg(wp)){const bg=E(\"div\",\"wallpaper-bg\");bg.style.backgroundImage='url(\"'+wp+'\")';wrap.append(bg)}\n    const m=E(\"div\",\"msgs\");const inp=E(\"input\");inp.placeholder=\"Сообщение…\";const sd=E(\"button\",null,\"➤\");const cp=E(\"div\",\"comp\");\n    const ph=E(\"button\",\"g\",\"📷\");const stBtn=E(\"button\",\"g\",\"🎨\");stBtn.title=\"Стикеры\";const gb=E(\"button\",\"g\",\"🎁\");\n    if(toUser)gb.onclick=()=>giftView(toUser);\n    ph.onclick=()=>pickImg(data=>sendMsg({photo:data}));stBtn.onclick=()=>openStickerPicker(cid,toUser);\n    cp.append(ph,stBtn,...(toUser?[gb]:[]),inp,sd);\n    const replyBar=E(\"div\");replyBar.style.cssText=\"display:none;padding:6px 12px;background:var(--pn);font-size:13px;justify-content:space-between;align-items:center\";\n    const replyTxt=E(\"span\");const replyClose=E(\"button\",\"t\",\"✕\");replyClose.onclick=()=>{replyTo=null;replyBar.style.display=\"none\"};replyBar.append(E(\"span\",null,\"↩ \"),replyTxt,replyClose);\n    wrap.append(m);p.append(wrap,replyBar,cp);window._chatCid=cid;\n    const sendMsg=(extra={})=>{const text=(extra.text!=null?extra.text:inp.value).trim();if(!text&&!extra.photo&&!extra.sticker&&!extra.gift)return;inp.value=\"\";const payload={cid,to:toUser,text:text||null,reply:replyTo,photo:extra.photo||null,sticker:extra.sticker||null,gift:extra.gift||null};if(replyTo){replyTo=null;replyBar.style.display=\"none\"}send(\"msg\",payload)};\n    sd.onclick=()=>sendMsg();inp.onkeydown=e=>{if(e.key===\"Enter\"){e.preventDefault();sendMsg()}};\n    const render=()=>{const msgs=(chats[cid]&&chats[cid].messages)||[];m.replaceChildren();if(!msgs.length){m.append(E(\"div\",\"empty\",\"Нет сообщений\"));return}msgs.forEach(x=>{const o=x.from===me;const b=E(\"div\",\"m\"+(o?\" o\":\"\")+(x.gift?\" gift-message\":\"\"));if(x.reply){const q=E(\"div\",\"reply-q\");q.append(E(\"b\",null,\"@\"+x.reply.from+\": \"),document.createTextNode((x.reply.text||\"\").slice(0,60)));b.append(q)}if(!toUser&&!o&&(cid===\"general\"||(cid&&(cid.startsWith(\"s~\")||cid.startsWith(\"g~\"))))){const n=nmE(\"div\",x.from);n.classList.add(\"n\");n.onclick=()=>profileView(x.from);b.append(n)}if(x.photo){const img=E(\"img\",\"ph\");img.src=x.photo;b.append(img)}if(x.sticker){const img=E(\"img\",\"ph\");img.src=x.sticker;img.style.maxWidth=\"130px\";b.append(img)}if(x.gift){const g=E(\"div\");g.style.textAlign=\"center\";g.append(gd(x.gift[0]),E(\"div\",null,\"подарок «\"+x.gift[1]+\"»\"));b.append(g)}if(x.text){const span=E(\"span\");x.text.split(/(@[a-z0-9_]{3,20})/gi).forEach(part=>{if(/^@[a-z0-9_]{3,20}$/i.test(part))span.append(E(\"span\",\"mention\",part));else span.append(document.createTextNode(part))});b.append(span)}b.append(E(\"span\",\"tm\",new Date(x.ts).toLocaleTimeString(\"ru\",{hour:\"2-digit\",minute:\"2-digit\"})));const reacs=x.reactions||{};const rd=E(\"div\",\"reacs\");Object.entries(reacs).forEach(([em,list])=>{if(!list.length)return;const r=E(\"span\",\"reac\"+(list.includes(me)?\" on\":\"\"),em+\" \"+list.length);r.onclick=e=>{e.stopPropagation();send(\"react\",{cid,mid:x.id,emoji:em})};rd.append(r)});b.append(rd);const act=E(\"div\",\"m-act\");const rb=E(\"button\",null,\"↩\");rb.onclick=e=>{e.stopPropagation();replyTo={id:x.id,text:x.text||\"вложение\",from:x.from};replyTxt.textContent=\"@\"+x.from+\": \"+(replyTo.text||\"\").slice(0,40);replyBar.style.display=\"flex\";inp.focus()};const eb=E(\"button\",null,\"😊\");eb.onclick=e=>{e.stopPropagation();const emojis=[\"👍\",\"❤️\",\"😂\",\"🔥\",\"😮\",\"😢\",\"👏\",\"🎉\"];const menu=E(\"div\");menu.style.cssText=\"position:absolute;background:var(--pn);border-radius:10px;padding:4px;display:flex;gap:4px;z-index:5\";emojis.forEach(em=>{const d=E(\"span\",null,em);d.style.cssText=\"cursor:pointer;font-size:18px\";d.onclick=ev=>{ev.stopPropagation();send(\"react\",{cid,mid:x.id,emoji:em});menu.remove()};menu.append(d)});eb.style.position=\"relative\";eb.append(menu);setTimeout(()=>document.addEventListener(\"click\",function cl(ev){if(!menu.contains(ev.target)){menu.remove();document.removeEventListener(\"click\",cl)}}),10)};act.append(rb,eb);b.append(act);b.onclick=()=>b.classList.toggle(\"show-act\");m.append(b)});m.scrollTop=m.scrollHeight};\n    window._renderMsgs=render;render();\n    let sx=0,sy=0; p.addEventListener(\"touchstart\",e=>{sx=e.touches[0].clientX;sy=e.touches[0].clientY},{passive:true});p.addEventListener(\"touchend\",e=>{const dx=e.changedTouches[0].clientX-sx,dy=e.changedTouches[0].clientY-sy;if(sx<42&&dx>95&&Math.abs(dy)<70){window._chatCid=null;window._renderMsgs=null;window._ru=null;p.close()}},{passive:true});\n  });\n}\n\nfunction openStickerPicker(cid,toUser){const list=users[me]?.stickers||[];push(p=>{hdr(p,\"Стикер\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const add=E(\"button\",\"g\",\"📷 Сделать стикер\");add.style.cssText=\"width:100%;margin-bottom:12px\";add.onclick=()=>pickImg(data=>{send(\"upd\",{stickers:[...(users[me].stickers||[]),{id:Date.now().toString(36),url:data}]});toast(\"Создан\");setTimeout(()=>{p.close();openStickerPicker(cid,toUser)},400)});s.append(add);if(!list.length)s.append(E(\"div\",\"empty\",\"Создайте стикер выше\"));const g=E(\"div\",\"gr\");list.forEach(st=>{const c=E(\"div\",\"gc\");const img=E(\"img\");img.src=st.url;img.style.cssText=\"width:64px;height:64px;object-fit:cover;border-radius:8px\";c.append(img);c.onclick=()=>{send(\"msg\",{cid,to:toUser,sticker:st.url});p.close()};g.append(c)});s.append(g);p.append(s)})}\nfunction createServer(){push(p=>{const t=E(\"input\");t.placeholder=\"Название сервера\";hdr(p,\"Новый сервер\",[\"Отмена\",()=>p.close()],[\"Создать\",()=>{if(!t.value.trim())return;send(\"createServer\",{title:t.value.trim()});p.close();toast(\"Создан\")}]);const c=E(\"div\",\"card fld\");c.style.margin=\"14px\";c.append(t);p.append(c)})}\nfunction searchUser(){push(p=>{hdr(p,\"Поиск\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const inp=E(\"input\");inp.placeholder=\"Точный юзернейм\";inp.autocapitalize=\"none\";const box=E(\"div\",\"fld\");box.append(inp);const res=E(\"div\");s.append(box,res);p.append(s);const go=()=>{res.replaceChildren();const q=inp.value.trim().replace(/^@/,\"\").toLowerCase();if(!q)return;if(users[q]&&q!==me){const r=E(\"div\",\"card row\");const w=E(\"div\");w.append(E(\"b\",null,dn(q)),E(\"small\",null,\"@\"+q));r.append(av(q),w);r.onclick=()=>{p.close();profileView(q)};res.append(r)}else res.append(E(\"div\",\"empty\",\"Не найден\"))};inp.oninput=go;setTimeout(()=>inp.focus(),100)})}\nfunction profileView(u){u=canonical(u);const d=users[u];if(!d)return;send(\"profileView\",{user:u});push(p=>{hdr(p,\"Профиль\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const b=E(\"div\",\"ban\");if(d.bannerType===\"video\"&&okVid(d.banner)){b.append(mkVid(d.banner))}else if(okImg(d.banner))b.style.background='url(\"'+d.banner+'\") center/cover';else b.style.background=\"linear-gradient(135deg,\"+col(u)+\"88,#111)\";const pc=E(\"div\",\"pc\");const a=av(u,\"big\");if(online(u))a.append(E(\"div\",\"dot\"));pc.append(a,nmE(\"h2\",u));if(d.earliest&&d.earliest<=100)pc.append(E(\"div\",\"earliest\",\"earliest #\"+d.earliest));pc.append(E(\"p\",null,\"@\"+u+\" · \"+(d.bio||\"\")));s.append(b,pc);const pv=E(\"div\",\"stats\");const vc=E(\"div\",null,String(d.profileViews||0));vc.append(E(\"small\",null,\"Просмотры профиля\"));pv.append(vc);s.append(pv);if(u!==me){const w=E(\"button\",null,\"Написать\");w.style.cssText=\"width:100%;margin-bottom:8px\";w.onclick=()=>{p.close();chatView(null,dn(u),u)};s.append(w);const blocked=(users[me].blacklist||[]).includes(u);const bl=E(\"button\",\"g\",blocked?\"Разблокировать\":\"В чёрный список\");bl.style.width=\"100%\";bl.onclick=()=>{const cur=users[me].blacklist||[];send(\"upd\",{blacklist:blocked?cur.filter(x=>x!==u):[...cur,u]});toast(blocked?\"Ок\":\"В ЧС\");p.close()};s.append(bl)}p.append(s)})}\nfunction giftView(to){push(p=>{hdr(p,to?\"Подарить @\"+to:\"Магазин\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const draw=()=>{s.replaceChildren();const u=users[me];s.append(E(\"div\",\"lab\",\"Баланс: \"+(u.fk||0)+\" ФК\"));if(to){s.append(E(\"div\",\"lab\",\"Ваши подарки\"));const inv=u.inv||[];const g=E(\"div\",\"gr\");inv.forEach((x,i)=>{const c=E(\"div\",\"gc\");c.append(gd(x.e),E(\"small\",null,x.n));c.onclick=()=>{const a=[...inv];a.splice(i,1);send(\"upd\",{inv:a});send(\"msg\",{to,gift:[x.e,x.n,x.p]});p.close();toast(\"Отправлено\")};g.append(c)});if(!inv.length)s.append(E(\"div\",\"empty\",\"Купите ниже\"));s.append(g)}s.append(E(\"div\",\"lab\",\"Магазин\"));const sh=E(\"div\",\"gr\");GIFTS.forEach(x=>{const c=E(\"div\",\"gc\");c.append(gd(x[0]),E(\"small\",null,x[1]),E(\"small\",null,x[2]+\" ФК\"));c.onclick=()=>{if((u.fk||0)<x[2])return toast(\"Мало ФК\");send(\"upd\",{fk:u.fk-x[2],inv:[...(u.inv||[]),{e:x[0],n:x[1],p:x[2],pin:false}]});setTimeout(draw,300)};sh.append(c)});s.append(sh)};draw();p.append(s)})}\nfunction adminView(){push(p=>{hdr(p,\"Админ\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const u=E(\"input\");u.placeholder=\"Юзернейм\";const a=E(\"input\");a.type=\"number\";a.placeholder=\"ФК\";const c=E(\"div\",\"card\");[u,a].forEach(i=>{const w=E(\"div\",\"fld\");w.append(i);c.append(w)});s.append(c);const btn=(t,fn)=>{const b=E(\"button\",null,t);b.style.cssText=\"width:100%;margin-bottom:6px\";b.onclick=fn;return b};s.append(btn(\"Выдать ФК\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"fk\",n:+a.value})));s.append(btn(\"Выдать ✓\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"verify\",v:true})));s.append(btn(\"Забанить\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"ban\",v:true})));s.append(E(\"div\",\"lab\",\"База данных\"));s.append(btn(\"⬇ Скачать базу данных\",async()=>{try{const r=await fetch(\"/admin/database\",{headers:{Authorization:\"Bearer \"+token}});if(!r.ok)throw new Error(\"HTTP \"+r.status);const blob=await r.blob();const url=URL.createObjectURL(blob);const link=E(\"a\");link.href=url;link.download=\"tfp-database-backup.json\";document.body.append(link);link.click();link.remove();URL.revokeObjectURL(url);toast(\"Резервная копия скачана\")}catch(e){toast(\"Не удалось скачать базу\")}}));const file=E(\"input\");file.type=\"file\";file.accept=\".json,application/json\";file.style.display=\"none\";s.append(btn(\"⬆ Загрузить базу данных\",()=>file.click()));file.onchange=async()=>{const f=file.files&&file.files[0];if(!f)return;if(!confirm(\"Заменить текущую базу данных содержимым файла? Сначала скачайте резервную копию.\")){file.value=\"\";return}try{const database=JSON.parse(await f.text());const r=await fetch(\"/admin/database\",{method:\"POST\",headers:{\"Content-Type\":\"application/json\",Authorization:\"Bearer \"+token},body:JSON.stringify({database})});const result=await r.json();if(!r.ok)throw new Error(result.error||\"Ошибка загрузки\");toast(\"База загружена: \"+result.users+\" пользователей\");setTimeout(()=>location.reload(),700)}catch(e){toast(\"Ошибка: \"+e.message)}finally{file.value=\"\"}};s.append(file,E(\"div\",\"empty\",\"Загрузка полностью заменяет текущие данные. Сначала скачайте резервную копию.\"));p.append(s)})}\n\n$a.append(E(\"div\",\"empty\",\"Подключение…\"));\nconnect();\n</script>\n</body></html>"
app.get("*", (req, res) => {
  res.type("html").send(HTML);
});

server.listen(PORT, () => {
  console.log("TFP Messenger → http://localhost:" + PORT);
});
