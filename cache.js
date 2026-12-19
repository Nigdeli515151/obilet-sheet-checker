// Bellek sinirli, yalniz basarili sonuclar; eski veri hata yerine sunulmaz.
export class JourneyCache {
  constructor({ttlMs = 60000, maxEntries = 50, maxBytes = 4 * 1024 * 1024, now = Date.now} = {}) {
    if (![ttlMs,maxEntries,maxBytes].every(v=>Number.isFinite(v)&&v>=0)) throw new Error('Gecersiz onbellek siniri.');
    Object.assign(this, {ttlMs, maxEntries, maxBytes, now});
    this.entries = new Map(); this.bytes = 0;
  }
  delete(key) {
    const item = this.entries.get(key);
    if (item) {this.bytes -= item.bytes; this.entries.delete(key);}
  }
  get(key) {
    const item = this.entries.get(key);
    if (!item) return null;
    if (item.expires <= this.now()) {this.delete(key); return null;}
    this.entries.delete(key); this.entries.set(key,item);
    return structuredClone(item.value);
  }
  set(key,value) {
    this.delete(key);
    if (this.ttlMs <= 0 || this.maxEntries <= 0) return;
    const bytes=Buffer.byteLength(JSON.stringify(value));
    if (bytes > this.maxBytes) return;
    for (const [k,item] of this.entries) if (item.expires <= this.now()) this.delete(k);
    while (this.entries.size >= this.maxEntries || this.bytes + bytes > this.maxBytes) this.delete(this.entries.keys().next().value);
    this.entries.set(key,{value:structuredClone(value),bytes,expires:this.now()+this.ttlMs});
    this.bytes += bytes;
  }
}
