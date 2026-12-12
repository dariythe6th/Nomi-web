// Client session state machine: Idle -> Searching -> ResultsReady -> Joining -> InGame (+ Error). Pure logic.
// Every request has an id (rid); a late reply with an old rid is ignored.
export class Lobby {
  constructor(filter = {}) { this.filter = filter; this.state = 'Idle'; this.rid = 0; this.error = null; this.results = []; this.session = null; }
  busy() { return this.state === 'Searching' || this.state === 'Joining'; }
  begin(kind) {
    if (this.busy()) return 0;                                   // repeated tap while a request is pending
    if (this.state === 'InGame' && kind !== 'leave' && kind !== 'destroy') return 0;
    this.rid++; this.error = null; this.state = kind === 'find' ? 'Searching' : 'Joining'; return this.rid;
  }
  finish(rid, ev) {
    if (rid !== this.rid || !this.busy()) return false;          // late / foreign callback
    switch (ev.op) {
      case 'list': {
        const f = this.filter;                                   // client-side check of project tag and build
        this.results = (ev.sessions || []).filter((s) => (!f.tag || s.tag === f.tag) && (!f.build || s.build === f.build));
        this.state = 'ResultsReady'; break;
      }
      case 'joined': this.session = ev.session; this.results = []; this.state = 'InGame'; break;
      case 'left': this.session = null; this.state = 'Idle'; break;
      case 'error': this.error = ev.code; this.state = 'Error'; break;
      default: return false;
    }
    return true;
  }
  timeout(rid) { if (rid !== this.rid || !this.busy()) return false; this.rid++; this.error = 'timeout'; this.state = 'Error'; return true; }
  destroyed(sid) {
    if (this.state !== 'InGame' || (sid != null && this.session?.id !== sid)) return false;
    this.rid++; this.session = null; this.error = 'destroyed'; this.state = 'Error'; return true;
  }
  fail(code) { this.rid++; this.error = code; this.state = 'Error'; }
  disconnect() { this.rid++; this.error = 'connection_lost'; this.results = []; this.session = null; this.state = 'Error'; }
}
