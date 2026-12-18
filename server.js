const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const crypto = require("crypto");

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });
const PORT = process.env.PORT || 3000;

const users = {};
const chats = {};
const sessions = {};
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

function publicUser(u) {
  if (!u) return null;
  const { hash: _, ...rest } = u;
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
        inv: [], stickers: [], verified: n === "tfp", frame: "pio", font: "n",
        status: "on", created: Date.now(), seen: Date.now(), blacklist: [], hideOnline: false,
        wallpaper: null, banner: null, bannerType: "color", statusMedia: null
      };
      if (!chats.general.meta.members.includes(n)) chats.general.meta.members.push(n);
      const token = uid();
      sessions[token] = n;
      me = n;
      sockets.set(ws, n);
      send(ws, { t: "auth", d: { token, user: publicUser(users[n]) } });
      broadcast({ t: "user", d: publicUser(users[n]) }, ws);
      return;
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
      broadcast({ t: "user", d: publicUser(u) }, ws);
      return;
    }

    if (t === "resume") {
      const n = sessions[d.token];
      if (!n || !users[n]) return send(ws, { t: "needAuth" });
      me = n;
      sockets.set(ws, n);
      users[n].seen = Date.now();
      send(ws, { t: "auth", d: { token: d.token, user: publicUser(users[n]) } });
      return;
    }

    if (!me) return send(ws, { t: "needAuth" });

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
      const allow = ["display","bio","bday","photo","banner","bannerType","music","frame","font","status","hideOnline","wallpaper","statusMedia","blacklist","fk","inv","stickers","hype","msgs","verified","banned"];
      for (const k of allow) if (d[k] !== undefined) u[k] = d[k];
      u.seen = Date.now();
      broadcast({ t: "user", d: publicUser(u) });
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
      if (d.to && !cid) {
        cid = [me, d.to].sort().join("_");
        if (!chats[cid]) {
          chats[cid] = { meta: { id: cid, type: "dm", members: [me, d.to], ts: Date.now() }, messages: [] };
          broadcast({ t: "chatMeta", d: chats[cid].meta });
        }
      }
      const c = chats[cid];
      if (!c) return send(ws, { t: "err", d: "Чат не найден" });
      if (c.meta.type === "server" && cid !== "general" && !(c.meta.members || []).includes(me))
        return send(ws, { t: "err", d: "Сначала вступите на сервер" });
      if (c.meta.type === "group" && !(c.meta.members || []).includes(me))
        return send(ws, { t: "err", d: "Вы не в этой группе" });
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
      broadcast({ t: "user", d: publicUser(u) });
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
      broadcast({ t: "react", d: { cid: d.cid, mid: d.mid, reactions: m.reactions } });
      return;
    }

    if (t === "seen") {
      if (users[me]) {
        users[me].seen = Date.now();
        broadcast({ t: "user", d: publicUser(users[me]) }, ws);
      }
      return;
    }

    if (t === "admin" && me === "tfp") {
      if (d.action === "export") {
        const dump = { users: {}, chats: {} };
        for (const [k, v] of Object.entries(users)) dump.users[k] = v;
        for (const [k, v] of Object.entries(chats)) dump.chats[k] = { meta: v.meta, messages: v.messages };
        send(ws, { t: "dbExport", d: dump });
        return;
      }
      if (d.action === "import") {
        try {
          const dump = d.data;
          if (!dump || !dump.users) return send(ws, { t: "err", d: "Неверный файл БД" });
          for (const k of Object.keys(users)) delete users[k];
          for (const k of Object.keys(chats)) delete chats[k];
          for (const [k, v] of Object.entries(dump.users)) users[k] = v;
          for (const [k, v] of Object.entries(dump.chats || {})) {
            chats[k] = { meta: v.meta || v, messages: v.messages || [] };
          }
          if (!chats.general) {
            chats.general = { meta: { id: "general", type: "server", title: "Общий сервер", owner: "system", members: Object.keys(users) }, messages: [] };
          }
          broadcast({ t: "needResync" });
          send(ws, { t: "ok", d: "БД загружена, пользователей: " + Object.keys(users).length });
        } catch (e) {
          send(ws, { t: "err", d: "Ошибка загрузки: " + (e.message || e) });
        }
        return;
      }
      const target = users[d.user];
      if (!target) return send(ws, { t: "err", d: "Не найден" });
      if (d.action === "fk") target.fk = Math.max(0, (target.fk || 0) + (d.n || 0));
      if (d.action === "verify") target.verified = !!d.v;
      if (d.action === "ban") target.banned = !!d.v;
      broadcast({ t: "user", d: publicUser(target) });
      send(ws, { t: "ok", d: "Готово" });
      return;
    }
  });

  ws.on("close", () => {
    if (me && users[me]) {
      users[me].seen = Date.now();
      broadcast({ t: "user", d: publicUser(users[me]) });
    }
    sockets.delete(ws);
  });
});

const HTML = 
"<!DOCTYPE html>\n<html lang=\"ru\"><head>\n<meta charset=\"utf-8\">\n<meta name=\"viewport\" content=\"width=device-width,initial-scale=1,viewport-fit=cover\">\n<title>TFP Messenger</title>\n<style>\n:root{color-scheme:dark;--bg:#050506;--pn:#16161a;--pn2:#1f1f25;--ln:#26262d;--tx:#f3f3f6;--mu:#85858f;--ac:#6d5ef5}\n*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}html,body{height:100%;margin:0;overflow:hidden;background:var(--bg)}\nbody{color:var(--tx);font:15px/1.35 -apple-system,Segoe UI,Roboto,sans-serif}\nbutton,input,textarea{font:inherit;color:inherit}button{background:var(--ac);border:0;border-radius:14px;padding:10px 16px;cursor:pointer}\nbutton:active{transform:scale(.94)}button.g{background:var(--pn2)}button.t{background:none;color:#8f84ff;padding:8px 12px;font-size:18px}\ninput,textarea{background:transparent;border:0;outline:0;width:100%;resize:none}\n#app{height:100%;max-width:520px;margin:0 auto;position:relative;overflow:hidden;padding-top:env(safe-area-inset-top,0)}\n.pg{position:absolute;inset:0;overflow:auto;padding:14px 14px 110px}\n.scr{position:absolute;inset:0;background:var(--bg);display:flex;flex-direction:column;z-index:5}\n.scr.out{opacity:0;transform:translateX(40px);transition:.2s}\n.sh{padding:12px 14px;display:flex;align-items:center;gap:10px;font-weight:600;justify-content:space-between}\n.sh b{flex:1;text-align:center}.sh .back{font-size:24px;padding:10px 16px;min-width:52px}\n.sc{flex:1;overflow:auto;padding:0 14px 30px}\n.auth{max-width:340px;margin:12vh auto;padding:24px;background:var(--pn);border-radius:20px;display:flex;flex-direction:column;gap:10px;text-align:center}\n.auth input{background:var(--pn2);border-radius:12px;padding:11px 12px}.auth h1{margin:0 0 4px;font-size:22px}\n.err{color:#f66;min-height:18px;font-size:13px}.tabs{display:flex;gap:6px}.tabs button{flex:1;background:var(--pn2)}.tabs .on{background:var(--ac)}\n.card{background:var(--pn);border-radius:16px;margin-bottom:10px;overflow:hidden}\n.row{display:flex;align-items:center;gap:12px;padding:12px 14px;cursor:pointer}.row:hover{background:var(--pn2)}\n.row small{display:block;color:var(--mu);font-size:13px}.row .r{margin-left:auto;color:var(--mu)}\n.av{width:48px;height:48px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-weight:700;flex:none;background-size:cover!important;position:relative;font-size:19px;overflow:hidden}\n.big{width:104px;height:104px;font-size:40px}.dot{position:absolute;right:2px;bottom:2px;width:14px;height:14px;border-radius:50%;background:#3ddc6f;border:3px solid var(--bg)}\n.fr-pio{box-shadow:0 0 0 3px #3ea0ff}.fr-lens{box-shadow:0 0 0 3px #7e6bff}.fr-ember{box-shadow:0 0 0 3px #ff9a3c}.fr-laurel{box-shadow:0 0 0 4px #e7b94a}.fr-spark{box-shadow:0 0 0 3px #ffd84a}.fr-coal{box-shadow:0 0 0 3px #8a5a3a}\n.ban{height:150px;margin:-14px -14px 0;background-size:cover!important;background-position:center;position:relative;overflow:hidden}\n.ban video{position:absolute;inset:0;width:100%;height:100%;object-fit:cover}\n.ban:after{content:\"\";position:absolute;inset:0;background:linear-gradient(transparent 40%,var(--bg));z-index:1}\n.pc{text-align:center;margin-top:-52px;position:relative;z-index:2}.pc .av{margin:0 auto}.pc h2{margin:10px 0 2px;font-size:24px}.pc p{margin:0;color:var(--mu);font-size:13px}\n.stats{display:flex;gap:8px;margin-bottom:10px}.stats div{flex:1;background:var(--pn);border-radius:14px;padding:11px 4px;text-align:center;font-size:20px;font-weight:700}.stats small{display:block;font-size:11px;font-weight:400;color:var(--mu)}\n.nav{position:absolute;left:12px;right:12px;bottom:calc(12px + env(safe-area-inset-bottom,0));display:flex;gap:2px;padding:6px;border-radius:34px;background:#1c1c22ee;backdrop-filter:blur(16px);box-shadow:0 8px 28px #000a;z-index:3}\n.nav div{flex:1;text-align:center;padding:7px 0 5px;font-size:11px;color:var(--mu);border-radius:28px;cursor:pointer}.nav b{display:block;font-size:20px;font-weight:400}\n.nav .on{background:#6d5ef52e;color:#fff}\n.msgs{flex:1;overflow:auto;padding:10px 14px;display:flex;flex-direction:column;gap:4px;position:relative;z-index:1}\n.m{max-width:80%;padding:8px 12px;border-radius:18px 18px 18px 5px;background:var(--pn2);align-self:flex-start;word-break:break-word;position:relative}\n.m.o{background:var(--ac);align-self:flex-end;border-radius:18px 18px 5px 18px}\n.m .n{font-size:12px;font-weight:700;color:#a99fff}.m .tm{font-size:11px;color:#fff8;float:right;margin:4px 0 0 10px}\n.m img.ph{max-width:100%;border-radius:12px;margin:4px 0;display:block}\n.comp{display:flex;gap:6px;padding:10px;align-items:center;flex-wrap:wrap;position:relative;z-index:1}\n.comp input{background:var(--pn2);border-radius:22px;padding:11px 16px;flex:1;min-width:80px}\n.empty{margin:auto;color:var(--mu);padding:20px;text-align:center}\n.fld{padding:10px 14px;border-bottom:1px solid var(--ln)}.fld small{color:var(--mu);font-size:11px;display:block}\n.lab{color:var(--mu);font-size:12px;margin:14px 6px 6px;text-transform:uppercase}\n.toast{position:fixed;left:50%;bottom:110px;transform:translateX(-50%);background:#333;padding:10px 16px;border-radius:14px;z-index:9}\n.gr{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-bottom:10px}\n.gc{background:var(--pn);border-radius:16px;padding:10px 4px;text-align:center;cursor:pointer}.gc small{display:block;color:var(--mu);font-size:12px}\n.ck{display:inline-block;width:15px;height:15px;border-radius:50%;background:var(--ac);color:#fff;font-size:10px;line-height:15px;text-align:center;margin-left:5px}\n.reply-q{background:rgba(0,0,0,.25);border-left:3px solid var(--ac);padding:4px 8px;margin-bottom:4px;border-radius:0 8px 8px 0;font-size:12px;color:#ccc}\n.reacs{display:flex;flex-wrap:wrap;gap:4px;margin-top:4px}\n.reac{background:rgba(255,255,255,.08);border-radius:12px;padding:2px 7px;font-size:13px;cursor:pointer}.reac.on{background:rgba(109,94,245,.35)}\n.m-act{display:none;position:absolute;top:-8px;right:4px;gap:2px;background:var(--pn);border-radius:10px;padding:2px}\n.m:hover .m-act,.m.show-act .m-act{display:flex}\n.m-act button{background:none;border:0;padding:4px 6px;font-size:14px;cursor:pointer}\n.mention{color:#8f84ff;font-weight:600}\n.status-row{display:flex;gap:12px;overflow-x:auto;padding:10px 0 14px}\n.st-item{flex:none;width:72px;text-align:center;cursor:pointer}\n.st-ring{width:64px;height:64px;border-radius:50%;padding:3px;background:linear-gradient(135deg,#6d5ef5,#ff6b9d,#ffd84a);margin:0 auto 4px}\n.st-ring .av{width:100%;height:100%;border:2px solid var(--bg)}\n.st-item small{font-size:11px;color:var(--mu);display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}\n.st-view{position:fixed;inset:0;background:#000;z-index:20;display:flex;flex-direction:column}\n.st-view img,.st-view video{flex:1;object-fit:contain;width:100%}\n.st-top{padding:14px;display:flex;align-items:center;gap:10px}\n.wallpaper-bg{position:absolute;inset:0;background-size:cover;background-position:center;opacity:.25;pointer-events:none;z-index:0}\n.chat-wrap{position:relative;flex:1;display:flex;flex-direction:column;overflow:hidden}\n.join-btn{margin:20px auto;display:block}\n.seg{display:flex;background:var(--pn);border-radius:12px;padding:3px;margin:10px 0}\n.seg div{flex:1;text-align:center;padding:8px;border-radius:10px;cursor:pointer}.seg .on{background:#2c2c34}\n.chk{display:flex;align-items:center;gap:10px;padding:10px 14px;cursor:pointer}\n.chk input{width:18px;height:18px}\n</style>\n</head><body><div id=\"app\"></div>\n<script>\nconst E=(t,c,x)=>{const e=document.createElement(t);if(c)e.className=c;if(x!=null)e.textContent=x;return e};\nconst $a=document.getElementById(\"app\");\nlet ws,me=null,token=null,users={},chats={},tab=\"servers\",pg,nav,replyTo=null;\nconst COL=[\"#e17076\",\"#7bc862\",\"#e5ca77\",\"#65aadd\",\"#a695e7\",\"#ee7aae\",\"#6ec9cb\",\"#faa774\"];\nconst col=s=>COL[[...s].reduce((a,c)=>a+c.charCodeAt(0),0)%8];\nconst okImg=v=>typeof v===\"string\"&&v.startsWith(\"data:image\");\nconst okVid=v=>typeof v===\"string\"&&v.startsWith(\"data:video\");\nconst ls={g:k=>{try{return localStorage.getItem(k)}catch(e){return null}},s:(k,v)=>{try{localStorage.setItem(k,v)}catch(e){}},d:k=>{try{localStorage.removeItem(k)}catch(e){}}};\nconst toast=t=>{const d=E(\"div\",\"toast\",t);document.body.append(d);setTimeout(()=>d.remove(),2400)};\nconst dn=u=>(users[u]&&users[u].display)||u;\nconst OWNER=\"tfp\";\nconst GIFTS=\"🧸 Мишка 15,💝 Сердце 15,🌹 Роза 25,🎂 Торт 50,🚀 Ракета 50,🏆 Кубок 100,💎 Алмаз 100,🎈 Шарик 10,🔥 Огонь 20,⭐ Звезда 30,🐱 Кот 40,🦄 Единорог 150,👑 Корона 250,💰 Мешок 500\".split(\",\").map(s=>{const p=s.trim().split(\" \");return[p[0],p[1],+p[2]]});\nfunction online(u){const d=users[u];if(!d||d.status===\"off\"||d.hideOnline)return false;return Date.now()-(d.seen||0)<90000}\nfunction isBlocked(a,b){return((users[a]||{}).blacklist||[]).includes(b)}\nfunction av(u,cls){const d=users[u]||{};const a=E(\"div\",\"av \"+(cls||\"\")+\" fr-\"+(d.frame||\"none\"),okImg(d.photo)?\"\":(d.display||u)[0].toUpperCase());a.style.background=okImg(d.photo)?'url(\"'+d.photo+'\") center/cover':col(u);return a}\nfunction push(build){const p=E(\"div\",\"scr\");p.close=()=>{p.classList.add(\"out\");setTimeout(()=>p.remove(),250)};build(p);$a.append(p);return p}\nfunction hdr(p,t,l,r){const h=E(\"div\",\"sh\");const a=E(\"button\",\"t back\",l[0]);a.onclick=l[1];const b=E(\"b\",null,t);const c=E(\"button\",\"t\",r?r[0]:\"\");if(r)c.onclick=r[1];h.append(a,b,c);p.append(h)}\nfunction nmE(t,u){const e=E(t,null,dn(u));if((users[u]||{}).verified)e.append(E(\"span\",\"ck\",\"✓\"));return e}\nfunction ids(){return Object.keys(users)}\nfunction send(t,d){if(ws&&ws.readyState===1)ws.send(JSON.stringify({t,d}))}\nfunction pickFile(accept,cb){const f=E(\"input\");f.type=\"file\";f.accept=accept;f.style.cssText=\"position:fixed;left:-999px\";document.body.append(f);f.onchange=()=>{const file=f.files[0];if(!file){f.remove();return}if(file.size>2.5e6){toast(\"Файл слишком большой\");f.remove();return}const r=new FileReader();r.onload=()=>{cb(r.result,file.type);f.remove()};r.readAsDataURL(file)};f.click()}\nfunction pickImg(cb){pickFile(\"image/*\",cb)}\nfunction pickVid(cb){pickFile(\"video/*\",cb)}\n\nfunction connect(){\n  const proto=location.protocol===\"https:\"?\"wss\":\"ws\";\n  ws=new WebSocket(proto+\"://\"+location.host);\n  ws.onopen=()=>{const t=ls.g(\"tfp_token\");if(t)send(\"resume\",{token:t});else authView()};\n  ws.onmessage=ev=>{\n    const {t,d}=JSON.parse(ev.data);\n    if(t===\"err\")toast(d);\n    if(t===\"needAuth\"){ls.d(\"tfp_token\");authView()}\n    if(t===\"auth\"){token=d.token;me=d.user.name;ls.s(\"tfp_token\",token);users[me]=d.user;start();send(\"sync\",{})}\n    if(t===\"sync\"){users=d.users||{};chats=d.chats||{};if(!chats.general)chats.general={meta:{id:\"general\",type:\"server\",title:\"Общий сервер\",members:[]},messages:[]};draw()}\n    if(t===\"user\"){users[d.name]=d;draw()}\n    if(t===\"chatMeta\"){if(!chats[d.id])chats[d.id]={meta:d,messages:[]};else chats[d.id].meta=d;draw()}\n    if(t===\"chatDeleted\"){delete chats[d.id];draw()}\n    if(t===\"msg\"){if(!chats[d.cid])chats[d.cid]={meta:{id:d.cid},messages:[]};if(!chats[d.cid].messages.find(m=>m.id===d.msg.id))chats[d.cid].messages.push(d.msg);if(window._chatCid===d.cid&&window._renderMsgs)window._renderMsgs()}\n    if(t===\"react\"){const c=chats[d.cid];if(!c)return;const m=c.messages.find(x=>x.id===d.mid);if(m){m.reactions=d.reactions;if(window._chatCid===d.cid&&window._renderMsgs)window._renderMsgs()}}\n    if(t===\"dbExport\"){const blob=new Blob([JSON.stringify(d)],{type:\"application/json\"});const a=document.createElement(\"a\");a.href=URL.createObjectURL(blob);a.download=\"tfp-database.json\";a.click();URL.revokeObjectURL(a.href);toast(\"БД скачана\")}\n    if(t===\"needResync\"){send(\"sync\",{});toast(\"База обновлена\")}\n    if(t===\"ok\"){if(typeof d===\"string\")toast(d)}\n  };\n  ws.onclose=()=>setTimeout(connect,2000);\n  setInterval(()=>{if(me)send(\"seen\",{})},30000);\n}\n\nfunction authView(msg){\n  $a.replaceChildren();me=null;let mode=\"in\";\n  const b=E(\"div\",\"auth\"),tb=E(\"div\",\"tabs\");\n  const bi=E(\"button\",\"on\",\"Вход\"),br=E(\"button\",null,\"Регистрация\");\n  const u=E(\"input\"),p=E(\"input\"),er=E(\"div\",\"err\",msg||\"\"),go=E(\"button\",null,\"Войти\");\n  u.placeholder=\"Юзернейм\";u.autocapitalize=\"none\";p.placeholder=\"Пароль\";p.type=\"password\";\n  const set=m=>{mode=m;bi.className=m===\"in\"?\"on\":\"\";br.className=m===\"up\"?\"on\":\"\";go.textContent=m===\"in\"?\"Войти\":\"Создать аккаунт\"};\n  bi.onclick=()=>set(\"in\");br.onclick=()=>set(\"up\");\n  go.onclick=()=>{const n=u.value.trim().replace(/^@/,\"\").toLowerCase();if(!n||!p.value)return er.textContent=\"Заполните поля\";go.disabled=true;er.textContent=\"\";send(mode===\"up\"?\"register\":\"login\",{user:n,pass:p.value});setTimeout(()=>go.disabled=false,1500)};\n  tb.append(bi,br);b.append(E(\"h1\",null,\"TFP\"),tb,u,p,er,go);$a.append(b);\n}\nfunction start(){$a.replaceChildren();pg=E(\"div\");$a.append(pg);buildNav();draw()}\nfunction out(){ls.d(\"tfp_token\");me=null;token=null;authView()}\nfunction buildNav(){\n  nav=E(\"div\",\"nav\");\n  [[\"servers\",\"▦\",\"Серверы\"],[\"chats\",\"💬\",\"Чаты\"],[\"status\",\"⭕\",\"Статусы\"],[\"me\",\"👤\",\"Вы\"]].forEach(t=>{\n    const d=E(\"div\",tab===t[0]?\"on\":\"\");d.append(E(\"b\",null,t[1]),E(\"span\",null,t[2]));\n    d.onclick=()=>{tab=t[0];[...nav.children].forEach(x=>x.classList.toggle(\"on\",x===d));pg.dataset.k=\"\";draw()};nav.append(d);\n  });$a.append(nav);\n}\n\nfunction draw(){\n  if(!pg||!me)return;\n  const st=pg.firstChild?pg.scrollTop:0,fresh=pg.dataset.k!==tab;pg.dataset.k=tab;\n  const n=E(\"div\",\"pg\");n.dataset.k=tab;\n  if(tab===\"servers\"){\n    const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Серверы\"));const a=E(\"button\",\"g\",\"＋\");a.onclick=()=>createServer();h.append(a);n.append(h);\n    const row=(id,title,sub,joined)=>{const c=E(\"div\",\"card row\");const i=E(\"div\",\"av\",\"▦\");i.style.background=col(id);const w=E(\"div\");w.append(E(\"b\",null,title),E(\"small\",null,sub));c.append(i,w);c.onclick=()=>{if(id!==\"general\"&&!joined){joinPrompt(id,title);return}chatView(id,title)};n.append(c)};\n    const gen=chats.general||{meta:{members:[]}};row(\"general\",\"Общий сервер\",(gen.meta.members||[]).length+\" участников · все здесь\",true);\n    Object.keys(chats).forEach(k=>{if(k===\"general\")return;const m=chats[k].meta;if(m.type!==\"server\")return;const joined=(m.members||[]).includes(me);row(k,m.title,\"@\"+m.owner+(joined?\"\":\" · вступить\"),joined)});\n  } else if(tab===\"chats\"){\n    const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Чаты\"));const add=E(\"button\",\"g\",\"＋\");add.title=\"Группа\";add.onclick=()=>createGroup();const sr=E(\"button\",\"t\",\"🔍\");sr.onclick=searchUser;h.append(add,sr);n.append(h);\n    Object.keys(chats).forEach(k=>{const m=chats[k].meta;if(m.type!==\"group\"||!(m.members||[]).includes(me))return;const c=E(\"div\",\"card row\");const i=E(\"div\",\"av\",\"👥\");i.style.background=col(k);const w=E(\"div\");w.append(E(\"b\",null,m.title),E(\"small\",null,(m.members||[]).length+\" участников\"));c.append(i,w);c.onclick=()=>chatView(k,m.title);n.append(c)});\n    n.append(E(\"div\",\"lab\",\"Люди\"));\n    const list=ids().filter(u=>u!==me&&!isBlocked(me,u)&&!isBlocked(u,me)).sort();\n    if(!list.length)n.append(E(\"div\",\"empty\",\"Найдите людей через 🔍\"));\n    list.forEach(u=>{const c=E(\"div\",\"card row\");const w=E(\"div\");w.append(nmE(\"b\",u),E(\"small\",null,online(u)?\"В сети\":\"@\"+u));c.append(av(u),w);c.onclick=()=>chatView(null,dn(u),u);n.append(c)});\n  } else if(tab===\"status\") statusView(n);\n  else meView(n);\n  pg.replaceWith(n);pg=n;pg.scrollTop=fresh?0:st;\n}\n\nfunction joinPrompt(id,title){push(p=>{hdr(p,title,[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");s.append(E(\"div\",\"empty\",\"Вступите на сервер, чтобы читать и писать.\"));const btn=E(\"button\",null,\"Вступить\");btn.className=\"join-btn\";btn.onclick=()=>{send(\"joinServer\",{id});p.close();toast(\"Вы вступили\");setTimeout(()=>chatView(id,title),300)};s.append(btn);p.append(s)})}\n\nfunction createGroup(){push(p=>{hdr(p,\"Новая группа\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const title=E(\"input\");title.placeholder=\"Название группы\";const box=E(\"div\",\"card fld\");box.append(E(\"small\",null,\"Название\"),title);s.append(box);s.append(E(\"div\",\"lab\",\"Участники\"));const selected=new Set();const list=E(\"div\",\"card\");ids().filter(u=>u!==me).sort().forEach(u=>{const row=E(\"div\",\"chk\");const cb=E(\"input\");cb.type=\"checkbox\";cb.onchange=()=>{if(cb.checked)selected.add(u);else selected.delete(u)};row.append(cb,av(u),E(\"span\",null,dn(u)));list.append(row)});s.append(list);const go=E(\"button\",null,\"Создать\");go.style.width=\"100%\";go.style.marginTop=\"12px\";go.onclick=()=>{if(!title.value.trim())return toast(\"Введите название\");send(\"createGroup\",{title:title.value.trim(),members:[...selected]});p.close();toast(\"Группа создана\")};s.append(go);p.append(s)})}\n\nfunction groupSettings(cid){const meta=chats[cid]?.meta;if(!meta||meta.type!==\"group\")return;const isOwner=meta.owner===me;push(p=>{hdr(p,\"Группа\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");s.append(E(\"div\",\"lab\",meta.title));s.append(E(\"div\",\"empty\",(meta.members||[]).length+\" участников · @\"+meta.owner));if(isOwner){const ren=E(\"button\",\"g\",\"Переименовать\");ren.style.cssText=\"width:100%;margin-bottom:8px\";ren.onclick=()=>{const t=prompt(\"Новое название\",meta.title);if(t&&t.trim()){send(\"updateGroup\",{id:cid,title:t.trim()});p.close();toast(\"Готово\")}};s.append(ren);const add=E(\"button\",\"g\",\"Участники\");add.style.cssText=\"width:100%;margin-bottom:8px\";add.onclick=()=>editGroupMembers(cid);s.append(add);const del=E(\"button\",\"g\",\"🗑 Удалить группу\");del.style.cssText=\"width:100%;margin-bottom:8px;color:#f66\";del.onclick=()=>{if(confirm(\"Удалить группу?\")){send(\"deleteGroup\",{id:cid});p.close();toast(\"Удалено\")}};s.append(del)}else{const leave=E(\"button\",\"g\",\"Выйти\");leave.style.width=\"100%\";leave.onclick=()=>{send(\"leaveGroup\",{id:cid});p.close();toast(\"Вы вышли\")};s.append(leave)}s.append(E(\"div\",\"lab\",\"Участники\"));(meta.members||[]).forEach(u=>{const r=E(\"div\",\"card row\");r.append(av(u),E(\"span\",null,dn(u)+(u===meta.owner?\" · владелец\":\"\")));r.onclick=()=>profileView(u);s.append(r)});p.append(s)})}\n\nfunction editGroupMembers(cid){const meta=chats[cid]?.meta;if(!meta)return;const selected=new Set(meta.members||[]);push(p=>{hdr(p,\"Участники\",[\"‹\",()=>p.close()],[\"✓\",()=>{send(\"updateGroup\",{id:cid,members:[...selected]});p.close();toast(\"Сохранено\")}]);const s=E(\"div\",\"sc\");const list=E(\"div\",\"card\");ids().filter(u=>u!==me).sort().forEach(u=>{const row=E(\"div\",\"chk\");const cb=E(\"input\");cb.type=\"checkbox\";cb.checked=selected.has(u);cb.onchange=()=>{if(cb.checked)selected.add(u);else selected.delete(u)};row.append(cb,av(u),E(\"span\",null,dn(u));list.append(row)});s.append(list);p.append(s)})}\n\nfunction statusView(n){const h=E(\"div\",\"sh\");h.append(E(\"b\",\"\",\"Статусы\"));n.append(h);const mine=E(\"div\",\"card row\");const myAv=av(me);if(users[me]?.statusMedia)myAv.style.boxShadow=\"0 0 0 3px #6d5ef5\";const mw=E(\"div\");mw.append(E(\"b\",null,\"Мой статус\"),E(\"small\",null,users[me]?.statusMedia?\"Открыть\":\"Добавить фото/видео\"));mine.append(myAv,mw);mine.onclick=()=>{if(users[me]?.statusMedia)viewStatus(me);else addStatus()};n.append(mine);const acts=E(\"div\");acts.style.cssText=\"display:flex;gap:8px;padding:0 0 10px\";const b1=E(\"button\",\"g\",\"📷 Фото\");b1.onclick=()=>addStatus(\"image\");const b2=E(\"button\",\"g\",\"🎬 Видео\");b2.onclick=()=>addStatus(\"video\");acts.append(b1,b2);n.append(acts);n.append(E(\"div\",\"lab\",\"Контакты\"));const contacts=ids().filter(u=>u!==me&&users[u]?.statusMedia&&!isBlocked(me,u));if(!contacts.length)n.append(E(\"div\",\"empty\",\"Нет статусов\"));const row=E(\"div\",\"status-row\");contacts.forEach(u=>{const item=E(\"div\",\"st-item\");const ring=E(\"div\",\"st-ring\");ring.append(av(u));item.append(ring,E(\"small\",null,dn(u)));item.onclick=()=>viewStatus(u);row.append(item)});n.append(row)}\nfunction addStatus(type){pickFile(type===\"video\"?\"video/*\":\"image/*\",(data,mime)=>{send(\"upd\",{statusMedia:{type:mime.startsWith(\"video\")?\"video\":\"image\",url:data,ts:Date.now()}});toast(\"Опубликовано\")})}\nfunction viewStatus(u){const sm=users[u]?.statusMedia;if(!sm)return;const v=E(\"div\",\"st-view\");const top=E(\"div\",\"st-top\");top.append(av(u),E(\"b\",null,dn(u)));const close=E(\"button\",\"t\",\"✕\");close.style.marginLeft=\"auto\";close.onclick=()=>v.remove();top.append(close);v.append(top);if(sm.type===\"video\"){const vid=E(\"video\");vid.src=sm.url;vid.autoplay=true;vid.controls=true;vid.playsInline=true;v.append(vid)}else{const img=E(\"img\");img.src=sm.url;v.append(img)}if(u===me){const del=E(\"button\",\"g\",\"Удалить\");del.style.margin=\"14px\";del.onclick=()=>{send(\"upd\",{statusMedia:null});v.remove();toast(\"Удалено\")};v.append(del)}document.body.append(v)}\n\nfunction meView(n){const d=users[me]||{};const b=E(\"div\",\"ban\");if(d.bannerType===\"video\"&&okVid(d.banner)){const vid=E(\"video\");vid.src=d.banner;vid.autoplay=true;vid.loop=true;vid.muted=true;vid.playsInline=true;b.append(vid)}else if(okImg(d.banner))b.style.background='url(\"'+d.banner+'\") center/cover';else b.style.background=\"linear-gradient(135deg,\"+col(me)+\"88,#111)\";const e=E(\"button\",\"g\",\"✎\");e.style.cssText=\"position:absolute;right:14px;top:14px;z-index:3;padding:8px 12px\";e.onclick=editView;b.append(e);const pc=E(\"div\",\"pc\");const a=av(me,\"big\");if(online(me))a.append(E(\"div\",\"dot\"));pc.append(a,nmE(\"h2\",me),E(\"p\",null,\"@\"+me+\" · \"+(d.bio||\"\")));n.append(b,pc);const st=E(\"div\",\"stats\");st.style.marginTop=\"14px\";[[ids().length-1,\"Контакты\"],[Object.values(chats).filter(c=>c.meta&&c.meta.type===\"server\").length,\"Серверы\"],[\"⚡ \"+(d.hype||0),\"Хайп\"]].forEach(x=>{const c=E(\"div\",null,String(x[0]));c.append(E(\"small\",null,x[1]));if(x[1]===\"Хайп\")c.style.color=\"#ffa43a\";st.append(c)});n.append(st);const card=E(\"div\",\"card\");const row=(icon,t,v,fn)=>{const r=E(\"div\",\"row\");r.append(E(\"span\",null,icon+\" \"+t),E(\"span\",\"r\",v));r.onclick=fn;card.append(r)};const SL={on:\"В сети\",dnd:\"Не беспокоить\",off:\"Невидимка\"};row(\"🟢\",\"Статус\",SL[d.status||\"on\"],()=>{const o=[\"on\",\"dnd\",\"off\"];send(\"upd\",{status:o[(o.indexOf(d.status||\"on\")+1)%3]})});row(\"🪙\",\"Баланс\",(d.fk||0)+\" ФК\",()=>giftView(null));row(\"🎁\",\"Подарки\",(d.inv||[]).length+\"\",()=>giftView(null));row(\"🎨\",\"Стикеры\",(d.stickers||[]).length+\"\",stickersView);row(\"🖼\",\"Обои\",d.wallpaper?\"Есть\":\"Нет\",wallpaperView);row(\"🔒\",\"Приватность\",\"ЧС\",privacyView);if(me===OWNER)row(\"🛠\",\"Админ\",\"›\",adminView);n.append(card);const c2=E(\"div\",\"card\");const r3=E(\"div\",\"row\");r3.append(E(\"span\",null,\"🚪 Выйти\"));r3.onclick=out;c2.append(r3);n.append(c2)}\n\nfunction wallpaperView(){push(p=>{hdr(p,\"Обои\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const btn=E(\"button\",null,\"Выбрать фото\");btn.style.width=\"100%\";btn.style.marginBottom=\"8px\";btn.onclick=()=>pickImg(data=>{send(\"upd\",{wallpaper:data});toast(\"Готово\");p.close()});const clr=E(\"button\",\"g\",\"Убрать\");clr.style.width=\"100%\";clr.onclick=()=>{send(\"upd\",{wallpaper:null});toast(\"Убрано\");p.close()};s.append(btn,clr);p.append(s)})}\nfunction stickersView(){push(p=>{hdr(p,\"Стикеры\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const add=E(\"button\",null,\"📷 Новый стикер\");add.style.width=\"100%\";add.style.marginBottom=\"12px\";add.onclick=()=>pickImg(data=>{send(\"upd\",{stickers:[...(users[me].stickers||[]),{id:Date.now().toString(36),url:data}]});toast(\"Создан\");setTimeout(()=>{p.close();stickersView()},300)});s.append(add);const list=users[me].stickers||[];if(!list.length)s.append(E(\"div\",\"empty\",\"Пока нет\"));const g=E(\"div\",\"gr\");list.forEach((st,i)=>{const c=E(\"div\",\"gc\");const img=E(\"img\");img.src=st.url;img.style.cssText=\"width:54px;height:54px;object-fit:cover;border-radius:8px\";c.append(img,E(\"small\",null,\"Удалить\"));c.onclick=()=>{send(\"upd\",{stickers:list.filter((_,j)=>j!==i)});toast(\"Удалён\");setTimeout(()=>{p.close();stickersView()},300)};g.append(c)});s.append(g);p.append(s)})}\nfunction privacyView(){push(p=>{hdr(p,\"Приватность\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const d=users[me]||{};const hideCard=E(\"div\",\"card\");const hideRow=E(\"div\",\"row\");hideRow.append(E(\"span\",null,\"Скрыть онлайн\"),E(\"span\",\"r\",d.hideOnline?\"Вкл\":\"Выкл\"));hideRow.onclick=()=>{send(\"upd\",{hideOnline:!d.hideOnline});setTimeout(()=>{p.close();privacyView()},200)};hideCard.append(hideRow);s.append(E(\"div\",\"lab\",\"Статус\"),hideCard);s.append(E(\"div\",\"lab\",\"Чёрный список\"));const bl=d.blacklist||[];if(!bl.length)s.append(E(\"div\",\"empty\",\"Пусто\"));else{const list=E(\"div\",\"card\");bl.forEach(u=>{const item=E(\"div\",\"row\");item.append(av(u),E(\"span\",null,\"@\"+u));const rm=E(\"span\",\"r\",\"✕\");rm.style.color=\"#f66\";rm.onclick=e=>{e.stopPropagation();send(\"upd\",{blacklist:bl.filter(x=>x!==u)});setTimeout(()=>{p.close();privacyView()},200)};item.append(rm);list.append(item)});s.append(list)}p.append(s)})}\n\nfunction editView(){const d=users[me]||{};const dr={display:d.display||me,bio:d.bio||\"\",photo:d.photo,banner:d.banner,bannerType:d.bannerType||\"color\"};push(p=>{hdr(p,\"Профиль\",[\"‹\",()=>p.close()],[\"✓\",()=>{send(\"upd\",{display:dr.display.trim().slice(0,64)||me,bio:dr.bio.slice(0,140),photo:dr.photo,banner:dr.banner,bannerType:dr.bannerType});p.close();toast(\"Сохранено\")}]);const s=E(\"div\",\"sc\");s.append(E(\"div\",\"lab\",\"Баннер — тип\"));const seg=E(\"div\",\"seg\");[[\"color\",\"Цвет\"],[\"image\",\"Фото\"],[\"video\",\"Видео\"]].forEach((x,i)=>{const t=E(\"div\",dr.bannerType===x[0]?\"on\":\"\",x[1]);t.onclick=()=>{dr.bannerType=x[0];if(x[0]===\"color\")dr.banner=null;[...seg.children].forEach(c=>c.classList.toggle(\"on\",c===t))};seg.append(t)});s.append(seg);const bb=E(\"button\",\"g\",\"📷 Фото-баннер\");bb.style.cssText=\"width:100%;margin-bottom:6px\";bb.onclick=()=>pickImg(data=>{dr.banner=data;dr.bannerType=\"image\";toast(\"Фото\");[...seg.children].forEach((c,i)=>c.classList.toggle(\"on\",i===1))});const bv=E(\"button\",\"g\",\"🎬 Видео-баннер\");bv.style.cssText=\"width:100%;margin-bottom:10px\";bv.onclick=()=>pickVid(data=>{dr.banner=data;dr.bannerType=\"video\";toast(\"Видео\");[...seg.children].forEach((c,i)=>c.classList.toggle(\"on\",i===2))});s.append(bb,bv);s.append(E(\"div\",\"lab\",\"Аватарка\"));const ab=E(\"button\",\"g\",\"Новая аватарка\");ab.style.cssText=\"width:100%;margin-bottom:10px\";ab.onclick=()=>pickImg(data=>{dr.photo=data;toast(\"Ок\")});s.append(ab);const fl=(l,k)=>{const w=E(\"div\",\"fld\");w.append(E(\"small\",null,l));const i=E(k===\"bio\"?\"textarea\":\"input\");i.value=dr[k]||\"\";if(k===\"bio\")i.rows=3;i.oninput=()=>dr[k]=i.value;w.append(i);return w};const c=E(\"div\",\"card\");c.append(fl(\"Имя\",\"display\"),fl(\"О себе\",\"bio\"));s.append(c);p.append(s)})}\n\nfunction chatView(cid,title,toUser){\n  if(toUser)cid=[me,toUser].sort().join(\"_\");\n  if(cid&&cid!==\"general\"&&chats[cid]?.meta?.type===\"server\"&&!(chats[cid].meta.members||[]).includes(me)){joinPrompt(cid,title);return}\n  if(cid&&chats[cid]?.meta?.type===\"group\"&&!(chats[cid].meta.members||[]).includes(me)){toast(\"Вы не в группе\");return}\n  push(p=>{\n    const isGroup=chats[cid]?.meta?.type===\"group\";\n    hdr(p,title,[\"‹\",()=>{window._chatCid=null;window._renderMsgs=null;p.close()}],isGroup?[\"⚙\",()=>groupSettings(cid)]:null);\n    const wrap=E(\"div\",\"chat-wrap\");const wp=users[me]?.wallpaper;if(okImg(wp)){const bg=E(\"div\",\"wallpaper-bg\");bg.style.backgroundImage='url(\"'+wp+'\")';wrap.append(bg)}\n    const m=E(\"div\",\"msgs\");const inp=E(\"input\");inp.placeholder=\"Сообщение…\";const sd=E(\"button\",null,\"➤\");const cp=E(\"div\",\"comp\");\n    const ph=E(\"button\",\"g\",\"📷\");const stBtn=E(\"button\",\"g\",\"🎨\");stBtn.title=\"Стикеры\";const gb=E(\"button\",\"g\",\"🎁\");\n    if(toUser)gb.onclick=()=>giftView(toUser);\n    ph.onclick=()=>pickImg(data=>sendMsg({photo:data}));stBtn.onclick=()=>openStickerPicker(cid,toUser);\n    cp.append(ph,stBtn,...(toUser?[gb]:[]),inp,sd);\n    const replyBar=E(\"div\");replyBar.style.cssText=\"display:none;padding:6px 12px;background:var(--pn);font-size:13px;justify-content:space-between;align-items:center\";\n    const replyTxt=E(\"span\");const replyClose=E(\"button\",\"t\",\"✕\");replyClose.onclick=()=>{replyTo=null;replyBar.style.display=\"none\"};replyBar.append(E(\"span\",null,\"↩ \"),replyTxt,replyClose);\n    wrap.append(m);p.append(wrap,replyBar,cp);window._chatCid=cid;\n    const sendMsg=(extra={})=>{const text=(extra.text!=null?extra.text:inp.value).trim();if(!text&&!extra.photo&&!extra.sticker&&!extra.gift)return;inp.value=\"\";const payload={cid,to:toUser,text:text||null,reply:replyTo,photo:extra.photo||null,sticker:extra.sticker||null,gift:extra.gift||null};if(replyTo){replyTo=null;replyBar.style.display=\"none\"}send(\"msg\",payload)};\n    sd.onclick=()=>sendMsg();inp.onkeydown=e=>{if(e.key===\"Enter\"){e.preventDefault();sendMsg()}};\n    const render=()=>{const msgs=(chats[cid]&&chats[cid].messages)||[];m.replaceChildren();if(!msgs.length){m.append(E(\"div\",\"empty\",\"Нет сообщений\"));return}msgs.forEach(x=>{const o=x.from===me;const b=E(\"div\",\"m\"+(o?\" o\":\"\"));if(x.reply){const q=E(\"div\",\"reply-q\");q.append(E(\"b\",null,\"@\"+x.reply.from+\": \"),document.createTextNode((x.reply.text||\"\").slice(0,60)));b.append(q)}if(!toUser&&!o&&(cid===\"general\"||(cid&&(cid.startsWith(\"s~\")||cid.startsWith(\"g~\"))))){const n=nmE(\"div\",x.from);n.classList.add(\"n\");n.onclick=()=>profileView(x.from);b.append(n)}if(x.photo){const img=E(\"img\",\"ph\");img.src=x.photo;b.append(img)}if(x.sticker){const img=E(\"img\",\"ph\");img.src=x.sticker;img.style.maxWidth=\"130px\";b.append(img)}if(x.gift){const g=E(\"div\");g.style.textAlign=\"center\";g.append(E(\"div\",null,x.gift[0]),E(\"div\",null,\"подарок «\"+x.gift[1]+\"»\"));b.append(g)}if(x.text){const span=E(\"span\");x.text.split(/(@[a-z0-9_]{3,20})/gi).forEach(part=>{if(/^@[a-z0-9_]{3,20}$/i.test(part))span.append(E(\"span\",\"mention\",part));else span.append(document.createTextNode(part))});b.append(span)}b.append(E(\"span\",\"tm\",new Date(x.ts).toLocaleTimeString(\"ru\",{hour:\"2-digit\",minute:\"2-digit\"})));const reacs=x.reactions||{};const rd=E(\"div\",\"reacs\");Object.entries(reacs).forEach(([em,list])=>{if(!list.length)return;const r=E(\"span\",\"reac\"+(list.includes(me)?\" on\":\"\"),em+\" \"+list.length);r.onclick=e=>{e.stopPropagation();send(\"react\",{cid,mid:x.id,emoji:em})};rd.append(r)});b.append(rd);const act=E(\"div\",\"m-act\");const rb=E(\"button\",null,\"↩\");rb.onclick=e=>{e.stopPropagation();replyTo={id:x.id,text:x.text||\"вложение\",from:x.from};replyTxt.textContent=\"@\"+x.from+\": \"+(replyTo.text||\"\").slice(0,40);replyBar.style.display=\"flex\";inp.focus()};const eb=E(\"button\",null,\"😊\");eb.onclick=e=>{e.stopPropagation();const emojis=[\"👍\",\"❤️\",\"😂\",\"🔥\",\"😮\",\"😢\",\"👏\",\"🎉\"];const menu=E(\"div\");menu.style.cssText=\"position:absolute;background:var(--pn);border-radius:10px;padding:4px;display:flex;gap:4px;z-index:5\";emojis.forEach(em=>{const d=E(\"span\",null,em);d.style.cssText=\"cursor:pointer;font-size:18px\";d.onclick=ev=>{ev.stopPropagation();send(\"react\",{cid,mid:x.id,emoji:em});menu.remove()};menu.append(d)});eb.style.position=\"relative\";eb.append(menu);setTimeout(()=>document.addEventListener(\"click\",function cl(ev){if(!menu.contains(ev.target)){menu.remove();document.removeEventListener(\"click\",cl)}}),10)};act.append(rb,eb);b.append(act);b.onclick=()=>b.classList.toggle(\"show-act\");m.append(b)});m.scrollTop=m.scrollHeight};\n    window._renderMsgs=render;render();\n  });\n}\n\nfunction openStickerPicker(cid,toUser){const list=users[me]?.stickers||[];push(p=>{hdr(p,\"Стикер\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const add=E(\"button\",\"g\",\"📷 Сделать стикер\");add.style.cssText=\"width:100%;margin-bottom:12px\";add.onclick=()=>pickImg(data=>{send(\"upd\",{stickers:[...(users[me].stickers||[]),{id:Date.now().toString(36),url:data}]});toast(\"Создан\");setTimeout(()=>{p.close();openStickerPicker(cid,toUser)},400)});s.append(add);if(!list.length)s.append(E(\"div\",\"empty\",\"Создайте стикер выше\"));const g=E(\"div\",\"gr\");list.forEach(st=>{const c=E(\"div\",\"gc\");const img=E(\"img\");img.src=st.url;img.style.cssText=\"width:64px;height:64px;object-fit:cover;border-radius:8px\";c.append(img);c.onclick=()=>{send(\"msg\",{cid,to:toUser,sticker:st.url});p.close()};g.append(c)});s.append(g);p.append(s)})}\nfunction createServer(){push(p=>{const t=E(\"input\");t.placeholder=\"Название сервера\";hdr(p,\"Новый сервер\",[\"Отмена\",()=>p.close()],[\"Создать\",()=>{if(!t.value.trim())return;send(\"createServer\",{title:t.value.trim()});p.close();toast(\"Создан\")}]);const c=E(\"div\",\"card fld\");c.style.margin=\"14px\";c.append(t);p.append(c)})}\nfunction searchUser(){push(p=>{hdr(p,\"Поиск\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const inp=E(\"input\");inp.placeholder=\"Точный юзернейм\";inp.autocapitalize=\"none\";const box=E(\"div\",\"fld\");box.append(inp);const res=E(\"div\");s.append(box,res);p.append(s);const go=()=>{res.replaceChildren();const q=inp.value.trim().replace(/^@/,\"\").toLowerCase();if(!q)return;if(users[q]&&q!==me){const r=E(\"div\",\"card row\");const w=E(\"div\");w.append(E(\"b\",null,dn(q)),E(\"small\",null,\"@\"+q));r.append(av(q),w);r.onclick=()=>{p.close();profileView(q)};res.append(r)}else res.append(E(\"div\",\"empty\",\"Не найден\"))};inp.oninput=go;setTimeout(()=>inp.focus(),100)})}\nfunction profileView(u){const d=users[u];if(!d)return;push(p=>{hdr(p,\"Профиль\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const b=E(\"div\",\"ban\");if(d.bannerType===\"video\"&&okVid(d.banner)){const vid=E(\"video\");vid.src=d.banner;vid.autoplay=true;vid.loop=true;vid.muted=true;vid.playsInline=true;b.append(vid)}else if(okImg(d.banner))b.style.background='url(\"'+d.banner+'\") center/cover';else b.style.background=\"linear-gradient(135deg,\"+col(u)+\"88,#111)\";const pc=E(\"div\",\"pc\");const a=av(u,\"big\");if(online(u))a.append(E(\"div\",\"dot\"));pc.append(a,nmE(\"h2\",u),E(\"p\",null,\"@\"+u+\" · \"+(d.bio||\"\")));s.append(b,pc);if(u!==me){const w=E(\"button\",null,\"Написать\");w.style.cssText=\"width:100%;margin-bottom:8px\";w.onclick=()=>{p.close();chatView(null,dn(u),u)};s.append(w);const blocked=(users[me].blacklist||[]).includes(u);const bl=E(\"button\",\"g\",blocked?\"Разблокировать\":\"В чёрный список\");bl.style.width=\"100%\";bl.onclick=()=>{const cur=users[me].blacklist||[];send(\"upd\",{blacklist:blocked?cur.filter(x=>x!==u):[...cur,u]});toast(blocked?\"Ок\":\"В ЧС\");p.close()};s.append(bl)}p.append(s)})}\nfunction giftView(to){push(p=>{hdr(p,to?\"Подарить @\"+to:\"Магазин\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const draw=()=>{s.replaceChildren();const u=users[me];s.append(E(\"div\",\"lab\",\"Баланс: \"+(u.fk||0)+\" ФК\"));if(to){s.append(E(\"div\",\"lab\",\"Ваши подарки\"));const inv=u.inv||[];const g=E(\"div\",\"gr\");inv.forEach((x,i)=>{const c=E(\"div\",\"gc\");c.append(E(\"div\",null,x.e),E(\"small\",null,x.n));c.onclick=()=>{const a=[...inv];a.splice(i,1);send(\"upd\",{inv:a});send(\"msg\",{to,gift:[x.e,x.n,x.p]});p.close();toast(\"Отправлено\")};g.append(c)});if(!inv.length)s.append(E(\"div\",\"empty\",\"Купите ниже\"));s.append(g)}s.append(E(\"div\",\"lab\",\"Магазин\"));const sh=E(\"div\",\"gr\");GIFTS.forEach(x=>{const c=E(\"div\",\"gc\");c.append(E(\"div\",null,x[0]),E(\"small\",null,x[1]),E(\"small\",null,x[2]+\" ФК\"));c.onclick=()=>{if((u.fk||0)<x[2])return toast(\"Мало ФК\");send(\"upd\",{fk:u.fk-x[2],inv:[...(u.inv||[]),{e:x[0],n:x[1],p:x[2],pin:false}]});setTimeout(draw,300)};sh.append(c)});s.append(sh)};draw();p.append(s)})}\nfunction adminView(){push(p=>{hdr(p,\"Админ\",[\"‹\",()=>p.close()]);const s=E(\"div\",\"sc\");const u=E(\"input\");u.placeholder=\"Юзернейм\";const a=E(\"input\");a.type=\"number\";a.placeholder=\"ФК\";const c=E(\"div\",\"card\");[u,a].forEach(i=>{const w=E(\"div\",\"fld\");w.append(i);c.append(w)});s.append(c);const btn=(t,fn,cls)=>{const b=E(\"button\",cls||null,t);b.style.cssText=\"width:100%;margin-bottom:6px\";b.onclick=fn;return b};s.append(btn(\"Выдать ФК\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"fk\",n:+a.value})));s.append(btn(\"Выдать ✓\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"verify\",v:true})));s.append(btn(\"Снять ✓\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"verify\",v:false}),\"g\"));s.append(btn(\"Забанить\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"ban\",v:true}),\"g\"));s.append(btn(\"Разбанить\",()=>send(\"admin\",{user:u.value.trim().toLowerCase(),action:\"ban\",v:false}),\"g\"));s.append(E(\"div\",\"lab\",\"База данных\"));s.append(btn(\"📥 Скачать БД\",()=>send(\"admin\",{action:\"export\"}),\"g\"));const fi=E(\"input\");fi.type=\"file\";fi.accept=\".json,application/json\";fi.style.display=\"none\";fi.onchange=async()=>{try{const text=await fi.files[0].text();const data=JSON.parse(text);if(!data.users)throw new Error(\"нет users\");send(\"admin\",{action:\"import\",data});toast(\"Загрузка…\")}catch(e){toast(\"Ошибка файла\")}};s.append(fi);s.append(btn(\"📤 Загрузить БД\",()=>fi.click(),\"g\"));s.append(E(\"div\",\"empty\",\"Скачайте БД перед перезапуском Render\"));p.append(s)})}\n\n$a.append(E(\"div\",\"empty\",\"Подключение…\"));\nconnect();\n</script>\n</body></html>";
app.get("*", (req, res) => {
  res.type("html").send(HTML);
});

server.listen(PORT, () => {
  console.log("TFP Messenger → http://localhost:" + PORT);
});
