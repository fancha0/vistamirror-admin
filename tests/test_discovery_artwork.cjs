const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");

const source = fs.readFileSync("runtime/discovery.js", "utf8");
const start = source.indexOf("function loadDetailArtwork(container)");
const end = source.indexOf("function relatedCard", start);
assert.ok(start > 0 && end > start);
let observer;
let timerId = 0;
const timers = new Map();
const context = {
  window: {
    IntersectionObserver: true,
    setTimeout(callback) {timers.set(++timerId, callback); return timerId;},
    clearTimeout(id) {timers.delete(id);},
  },
  IntersectionObserver: class {
    constructor(callback) {this.callback = callback; this.observed = new Set(); observer = this;}
    observe(image) {this.observed.add(image);}
    unobserve(image) {this.observed.delete(image);}
    disconnect() {this.observed.clear();}
  },
};
vm.createContext(context);
vm.runInContext(`${source.slice(start, end)};this.loadDetailArtwork=loadDetailArtwork;`, context);
const images = Array.from({length: 12}, (_, index) => ({
  dataset: {artwork: `/api/moviepilot/image?path=poster${index}.jpg&size=w342`},
  style: {}, isConnected: true, listeners: new Map(), requests: [],
  addEventListener(event, handler) {this.listeners.set(event, handler);},
  removeEventListener(event) {this.listeners.delete(event);},
  set src(value) {this.requests.push(value);},
  remove() {this.isConnected = false;},
}));
const dispose = context.loadDetailArtwork({querySelectorAll() {return images;}});
assert.equal(images.filter(image => image.requests.length).length, 0, "offscreen artwork must wait");
observer.callback(images.slice(0, 10).map(target => ({target, isIntersecting: true})));
assert.equal(images.filter(image => image.requests.length).length, 4, "only four downloads start at once");
images[0].listeners.get("load")();
assert.equal(images[0].style.opacity, "1");
assert.equal(images[4].requests.length, 1, "one completion starts one waiting image");
images[1].listeners.get("error")();
assert.equal(timers.size, 1, "temporary errors schedule one retry");
assert.equal(images[5].requests.length, 1, "an error does not stall the queue");
for (const index of [2, 3, 4, 5, 6, 7, 8, 9]) images[index].listeners.get("load")();
assert.equal(images[10].requests.length, 0, "unseen images are not prefetched");
const retry = timers.values().next().value;
timers.clear(); retry();
assert.equal(images[1].requests.length, 2);
assert.ok(images[1].requests[1].endsWith("&retry=1"));
images[1].listeners.get("error")();
assert.equal(images[1].isConnected, false, "a second error falls back instead of retrying forever");
assert.equal(timers.size, 0);
observer.callback([{target: images[10], isIntersecting: true}]);
images[10].listeners.get("error")();
assert.equal(timers.size, 1);
dispose();
assert.equal(timers.size, 0, "closing the dialog cancels pending retries");
assert.equal(observer.observed.size, 0);
assert.equal(images[10].listeners.size, 0);
observer.callback([{target: images[11], isIntersecting: true}]);
assert.equal(images[11].requests.length, 0, "closed dialogs do not start more downloads");
console.log("Discovery artwork: bounded loading, visibility, retry and cleanup passed.");
