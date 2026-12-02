const http=require("http"),fs=require("fs"),path=require("path"),crypto=require("crypto"),zlib=require("zlib");
const PORT=process.env.PORT||8080,S={},L=new Set();
const MIME={".mp3":"audio/mpeg",".ogg":"audio/ogg",".wav":"audio/wav",".glb":"model/gltf-binary",".png":"image/png",".jpg":"image/jpeg",".jpeg":"image/jpeg",".webp":"image/webp",".svg":"image/svg+xml",".ico":"image/x-icon"};
const DIRS=["models","sounds","icons"];
/* шукаємо файл: точний шлях → корінь → models/ sounds/ icons/ */
function findFile(u,cb){
 let rel;try{rel=path.normalize(decodeURIComponent(u)).replace(/^[\\/]+/,"")}catch{return cb(null)}
 if(rel.split(/[\\/]/).includes(".."))return cb(null);
 const bn=path.basename(rel),c=[path.join(__dirname,rel),path.join(__dirname,bn),...DIRS.map(d=>path.join(__dirname,d,bn))]
  .filter(p=>p.startsWith(__dirname+path.sep));
 (function next(i){
  if(i>=c.length)return cb(null);
  fs.stat(c[i],(e,st)=>e||!st.isFile()?next(i+1):cb(c[i],st))})(0)}
function sendFile(q,r,fp,st,type){
 const h={"Content-Type":type,"Accept-Ranges":"bytes","Cache-Control":"public, max-age=3600"};
 const m=/^bytes=(\d*)-(\d*)$/.exec(q.headers.range||"");
 if(m&&(m[1]||m[2])){
  let a=m[1]?+m[1]:Math.max(0,st.size-+m[2]),b=m[1]&&m[2]?+m[2]:st.size-1;
  b=Math.min(b,st.size-1);
  if(a>b||a>=st.size){r.writeHead(416,{"Content-Range":"bytes */"+st.size});return r.end()}
  h["Content-Range"]="bytes "+a+"-"+b+"/"+st.size;h["Content-Length"]=b-a+1;r.writeHead(206,h);
  return fs.createReadStream(fp,{start:a,end:b}).pipe(r)}
 h["Content-Length"]=st.size;r.writeHead(200,h);fs.createReadStream(fp).pipe(r)}
const srv=http.createServer((q,r)=>{
 const u=q.url.split("?")[0],type=MIME[path.extname(u).toLowerCase()];
 if(type)return findFile(u,(fp,st)=>{
  if(!fp){console.log("404:",u);r.writeHead(404,{"Content-Type":"text/plain; charset=utf-8"});return r.end("not found: "+u)}
  sendFile(q,r,fp,st,type)});
 fs.readFile(path.join(__dirname,"index.html"),(e,d)=>{
  if(e){r.writeHead(404);return r.end("index.html не знайдено")}
  const enc=q.headers["accept-encoding"]||"";
  if(enc.includes("gzip")){zlib.gzip(d,(err,gz)=>{
   if(err){r.writeHead(200,{"Content-Type":"text/html; charset=utf-8"});return r.end(d)}
   r.writeHead(200,{"Content-Type":"text/html; charset=utf-8","Content-Encoding":"gzip"});r.end(gz)})}
  else{r.writeHead(200,{"Content-Type":"text/html; charset=utf-8"});r.end(d)}});
});
srv.on("upgrade",(q,s)=>{
 const k=q.headers["sec-websocket-key"];if(!k)return s.destroy();
 s.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+
  crypto.createHash("sha1").update(k+"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64")+"\r\n\r\n");
 const c={s,id:null,i:null,links:new Set(),buf:Buffer.alloc(0)};L.add(c);
 s.on("data",d=>{c.buf=Buffer.concat([c.buf,d]);let f;while((f=frame(c)))handle(c,f)});
 s.on("close",()=>{L.delete(c);if(c.id&&S[c.id]===c)delete S[c.id];for(const l of c.links)if(S[l])out(S[l],{t:"gone",from:c.id})});
 s.on("error",()=>s.destroy())});
function frame(c){const b=c.buf;if(b.length<2)return null;let n=b[1]&127,o=2;
 if(n===126){if(b.length<4)return null;n=b.readUInt16BE(2);o=4}else if(n===127){c.s.destroy();return null}
 const m=b[1]&128;if(b.length<o+(m?4:0)+n)return null;const mk=m?b.slice(o,o+4):null;o+=m?4:0;
 const p=Buffer.from(b.slice(o,o+n));if(mk)for(let i=0;i<n;i++)p[i]^=mk[i&3];
 const op=b[0]&15;c.buf=b.slice(o+n);return{op,p}}
function out(c,o){try{const p=Buffer.from(JSON.stringify(o)),n=p.length;
 c.s.write(Buffer.concat([n<126?Buffer.from([0x81,n]):Buffer.from([0x81,126,n>>8,n&255]),p]))}catch{}}
function handle(c,{op,p}){
 if(op===8)return c.s.end();
 if(op===9){c.s.write(Buffer.concat([Buffer.from([0x8A,p.length]),p]));return}
 if(op!==1)return;let m;try{m=JSON.parse(p)}catch{return}
 if(m.t==="reg"){const id=String(m.id||"c"+crypto.randomBytes(4).toString("hex")).slice(0,24);
  if(S[id])return out(c,{t:"taken"});c.id=id;S[id]=c;out(c,{t:"ready",id})}
 else if(!c.id)return;
 else if(m.t==="to"){const T=S[m.to];if(!T)return out(c,{t:"nopeer"});c.links.add(m.to);T.links.add(c.id);out(T,{t:"from",from:c.id,d:m.d})}
 else if(m.t==="lobby")c.i=m.i;
 else if(m.t==="list")out(c,{t:"list",l:[...L].filter(x=>x.i).map(x=>x.i)})}
srv.listen(PORT,()=>console.log("ПОТАПЧУК працює (gzip + mp3): http://0.0.0:"+PORT));
