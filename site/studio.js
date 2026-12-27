'use strict';

// Native links keep their destinations, history, and modifier-click behavior.
const nav = document.querySelector('nav');
const menu = nav.querySelector('.menu');
const compact = matchMedia('(max-width: 760px)');
function setMenu(open) {
  menu.setAttribute('aria-expanded', String(open));
}
menu.hidden = false;
menu.addEventListener('click', () => setMenu(menu.getAttribute('aria-expanded') !== 'true'));
document.addEventListener('click', event => {
  if (!nav.contains(event.target) || event.target.closest('a')) setMenu(false);
});
document.addEventListener('focusin', event => {
  if (!nav.contains(event.target)) setMenu(false);
});
nav.addEventListener('keydown', event => {
  if (event.key === 'Escape' && menu.getAttribute('aria-expanded') === 'true') {
    setMenu(false);
    menu.focus();
  }
});
compact.addEventListener('change', () => setMenu(false));

const tabs = Array.from(document.querySelectorAll('.tab'));
function selectTab(selected) {
  tabs.forEach(tab => {
    const active = tab === selected;
    tab.setAttribute('aria-selected', String(active));
    tab.tabIndex = active ? 0 : -1;
    document.getElementById(tab.getAttribute('aria-controls')).hidden = !active;
  });
}
tabs.forEach((tab, index) => {
  tab.addEventListener('click', () => selectTab(tab));
  tab.addEventListener('keydown', event => {
    if (event.altKey || event.metaKey || event.ctrlKey) return;
    let next;
    switch (event.key) {
      case 'ArrowLeft': next = (index + tabs.length - 1) % tabs.length; break;
      case 'ArrowRight': next = (index + 1) % tabs.length; break;
      case 'Home': next = 0; break;
      case 'End': next = tabs.length - 1; break;
      default: return;
    }
    event.preventDefault();
    selectTab(tabs[next]);
    tabs[next].focus();
  });
});
const ua = navigator.userAgent;
const platform = /Windows/.test(ua) ? 'windows' : /Mac/.test(ua) ? 'macos' : /Linux/.test(ua) ? 'linux' : null;
if (platform) selectTab(tabs.find(tab => tab.dataset.tab === platform));

// Highlight the current destination without hijacking scroll, touch or keyboard events.
const links = Array.from(nav.querySelectorAll('.nav-links a[href^="#"]'));
const chapters = Array.from(document.querySelectorAll('main > section'));
function markChapter() {
  const edge = nav.getBoundingClientRect().bottom + innerHeight * .25;
  let current = '';
  for (const chapter of chapters) {
    if (chapter.getBoundingClientRect().top > edge) break;
    current = '#' + chapter.id;
  }
  for (const link of links) {
    if (link.hash === current) link.setAttribute('aria-current', 'location');
    else link.removeAttribute('aria-current');
  }
}
addEventListener('scroll', markChapter, { passive: true });
addEventListener('resize', markChapter);
markChapter();

const still = matchMedia('(prefers-reduced-motion: reduce)');
const play = document.getElementById('play');
const frame = document.getElementById('frame');
const clock = document.getElementById('tc');
const tram = document.querySelector('.tram');
const distant = document.querySelector('.far-car');
const sky = document.querySelector('.clouds');
const birds = document.querySelector('.birds');
const rate = 24;
const lengthInFrames = Number(frame.max) + 1;

// Draw the audio strip once. The illustration has no audio or network dependency.
let waveform = '';
for (let x = 0; x < 800; x += 2) {
  const peak = 1 + Math.abs(Math.sin(x * .11) * Math.cos(x * .026)) * (5 + 3 * Math.sin(x * 5.7));
  waveform += 'M' + x + ' ' + (9 - peak).toFixed(1) + 'v' + (peak * 2).toFixed(1);
}
document.querySelector('.wave path').setAttribute('d', waveform);

function draw(n) {
  const phase = n / lengthInFrames * 2 * Math.PI;
  const travel = Math.sin(phase);
  // Follow the endpoints of the two ropes in the 1600 x 760 illustration.
  const x = 1290 + 102 * travel;
  const y = 12 + (1600 - x) * 409 / 830;
  tram.style.left = x / 16 + '%';
  tram.style.top = y / 7.6 + '%';
  tram.style.transform = 'translate(-50%, -6.122%) rotate(' + (Math.sin(phase * 6) * .85) + 'deg)';
  const smallX = 1010 - 88 * travel;
  distant.style.transform = 'translate(' + smallX + 'px,' + (72 + (1600 - smallX) * 435 / 850) + 'px)';
  sky.style.transform = 'translateX(' + (travel * 54) + 'px)';
  birds.style.transform = 'translate(' + (Math.sin(phase * 2) * 28) + 'px,' + (Math.sin(phase * 4) * 12) + 'px)';
  frame.value = n;
  const pad = value => String(value).padStart(2, '0');
  const tc = '00:00:' + pad(Math.floor(n / rate)) + ':' + pad(n % rate);
  clock.textContent = tc;
  frame.setAttribute('aria-valuetext', tc);
  frame.parentElement.style.setProperty('--head', n / (lengthInFrames - 1) * 100 + '%');
}

let running = !still.matches;
let visible = true;
let request;
let start;
let offset;
function tick(now) {
  const n = (offset + Math.floor(Math.max(0, now - start) * rate / 1000)) % lengthInFrames;
  if (n !== frame.valueAsNumber) draw(n);
  request = requestAnimationFrame(tick);
}

// One unit is a quarter turn, starting at Download. Hold at Wait without advancing.
function cyclePosition(elapsed) {
  const travel = 1500;
  const hold = 3400;
  const t = elapsed % (4 * travel + hold);
  if (t >= travel && t < travel + hold) {
    return 1 + .012 * Math.sin((t - travel) / hold * 40);
  }
  const position = (t < travel ? t : t - hold) / travel;
  const corner = Math.floor(position);
  const u = position - corner;
  return corner + u * u * (3 - 2 * u);
}

const cycle = document.querySelector('.cycle');
const runner = cycle.querySelector('.runner');
const ringPupils = cycle.querySelector('.pupils');
const stages = cycle.querySelectorAll('li');
let currentStage = 1;
let cycleVisible = !('IntersectionObserver' in window);
let cycleFrame;
let cycleTime = 0;
let lastTick;
let gazeX = 0;
let gazeY = 0;

function setStage(index) {
  if (index === currentStage) return;
  stages[currentStage].classList.remove('is-current');
  stages[index].classList.add('is-current');
  currentStage = index;
}

function animateCycle(now) {
  cycleTime += now - (lastTick ?? now);
  lastTick = now;
  const position = cyclePosition(cycleTime);
  // The square starts at the left edge of the SVG, so 45 degrees is upper left.
  const angle = 45 + 90 * position;
  runner.style.transform = 'rotate(' + angle.toFixed(2) + 'deg)';
  setStage(Math.round(position) % 4);

  const radians = angle * Math.PI / 180;
  gazeX += (-8 * Math.cos(radians) - gazeX) * .2;
  gazeY += (-7 * Math.sin(radians) - gazeY) * .2;
  ringPupils.style.transform = 'translate(' + gazeX.toFixed(2) + 'px,' + gazeY.toFixed(2) + 'px)';
  cycleFrame = requestAnimationFrame(animateCycle);
}

function syncCycle() {
  cancelAnimationFrame(cycleFrame);
  lastTick = undefined;
  if (still.matches) {
    runner.style.transform = '';
    ringPupils.style.transform = '';
    setStage(1);
  } else if (running && cycleVisible && !document.hidden) {
    cycleFrame = requestAnimationFrame(animateCycle);
  }
}

// A decorative field of synthetic tiles. Refresh one band of scattered cells at a
// time so the search window reads clearly without flashing the entire background.
function noiseTiles(step) {
  let path = '';
  for (let i = 0; i < 480; i++) {
    const phase = Math.floor((step + i % 7) / 7);
    const seed = Math.sin(i * 73.31 + phase * 47.13) * 4317.7;
    if (seed - Math.floor(seed) < .51) {
      path += 'M' + (6 + i % 30 * 8) + ' ' + (6 + Math.floor(i / 30) * 8) + 'h8v8h-8z';
    }
  }
  return path;
}

function scanPosition(time, pointer) {
  if (pointer) return {
    x: Math.max(54, Math.min(198, pointer.x)),
    y: Math.max(56, Math.min(84, pointer.y))
  };
  return { x: 126 + 67 * Math.sin(time * .85), y: 70 + 11 * Math.sin(time * 1.7) };
}

const searchCat = document.querySelector('.search-cat');
const tiles = document.getElementById('noise');
const aperture = document.getElementById('aperture');
const rim = document.getElementById('rim');
let scanning = !('IntersectionObserver' in window);
let lensPointer = null;
let scanFrame;
let lastTiles = -1;
function moveLens(time, pointer) {
  const { x, y } = scanPosition(time, pointer);
  for (const circle of [aperture, rim]) {
    circle.setAttribute('cx', x);
    circle.setAttribute('cy', y);
  }
}
function scan(now) {
  const step = Math.floor(now / 145);
  if (step !== lastTiles) {
    tiles.setAttribute('d', noiseTiles(step));
    lastTiles = step;
  }
  moveLens(now / 1000, lensPointer);
  scanFrame = requestAnimationFrame(scan);
}
function syncScan() {
  cancelAnimationFrame(scanFrame);
  searchCat.disabled = still.matches || !running;
  if (searchCat.disabled || !scanning || document.hidden || searchCat.getAttribute('aria-pressed') === 'true') {
    lensPointer = null;
    moveLens(0, null);
    return;
  }
  scanFrame = requestAnimationFrame(scan);
}
searchCat.addEventListener('pointermove', event => {
  if (event.pointerType === 'touch' || searchCat.disabled || searchCat.getAttribute('aria-pressed') === 'true') return;
  const box = searchCat.getBoundingClientRect();
  lensPointer = { x: (event.clientX - box.left) / box.width * 252, y: (event.clientY - box.top) / box.height * 140 };
});
searchCat.addEventListener('pointerleave', () => { lensPointer = null; });
searchCat.addEventListener('click', () => {
  searchCat.setAttribute('aria-pressed', String(searchCat.getAttribute('aria-pressed') !== 'true'));
  syncScan();
});
tiles.setAttribute('fill', '#102e34');
tiles.setAttribute('d', noiseTiles(0));

function sync() {
  syncCycle();
  syncScan();
  cancelAnimationFrame(request);
  play.classList.toggle('paused', !running);
  play.setAttribute('aria-label', running ? 'Pause animation' : 'Play animation');
  document.documentElement.classList.toggle('paused', !running);
  if (!running || document.hidden) restEyes();
  if (running && visible && !document.hidden) {
    start = performance.now();
    offset = frame.valueAsNumber;
    request = requestAnimationFrame(tick);
  }
}
// Work in the cat's own SVG coordinates, including the angle of the final portrait.
// The pupil radius is 8, leaving just under 8 units to the edge of the white.
function pupilOffset(matrix, x, y) {
  const dx = x - matrix.e;
  const dy = y - matrix.f;
  const u = matrix.a * dx + matrix.b * dy;
  const v = matrix.c * dx + matrix.d * dy;
  const distance = Math.max(Math.hypot(u, v), 100 * (matrix.a ** 2 + matrix.b ** 2), 0.001);
  return { x: 7 * u / distance, y: 7 * v / distance };
}

const eyes = Array.from(document.querySelectorAll('.gaze'));
// Give each cat its own blink phase, including the two sharing a folder.
eyes.forEach((eye, i) => {
  eye.style.setProperty('--blink-offset', -(i * 2.73 % 15) + 's');
});
let aim = null;
let gazeFrame = 0;
function updateGaze() {
  gazeFrame = 0;
  for (const eye of eyes) {
    const pupils = eye.querySelector('.pupils');
    if (pupils === ringPupils) continue;
    const matrix = aim && eye.getScreenCTM();
    if (!matrix || matrix.f < -100 || matrix.f > innerHeight + 100) {
      pupils.style.transform = '';
      continue;
    }
    const { x, y } = pupilOffset(matrix, aim.x, aim.y);
    pupils.style.transform = 'translate(' + x + 'px,' + y + 'px)';
  }
}
function lookAt(target) {
  if (still.matches || !running) return;
  aim = target;
  if (!gazeFrame) gazeFrame = requestAnimationFrame(updateGaze);
}
function restEyes() {
  if (!aim) return;
  aim = null;
  cancelAnimationFrame(gazeFrame);
  updateGaze();
}
addEventListener('pointermove', event => {
  if (event.pointerType !== 'touch') lookAt({ x: event.clientX, y: event.clientY });
}, { passive: true });
addEventListener('pointerdown', event => {
  if (event.pointerType === 'touch') lookAt({ x: event.clientX, y: event.clientY });
}, { passive: true });
document.addEventListener('focusin', event => {
  if (!event.target.matches(':focus-visible')) return;
  const box = event.target.getBoundingClientRect();
  lookAt({ x: box.left + box.width / 2, y: box.top + box.height / 2 });
});
document.addEventListener('pointerleave', restEyes);
addEventListener('blur', restEyes);
addEventListener('scroll', () => { if (aim) lookAt(aim); }, { passive: true });

play.addEventListener('click', () => {
  running = !running;
  sync();
});
frame.addEventListener('input', () => {
  running = false;
  sync();
  draw(frame.valueAsNumber);
});
still.addEventListener('change', () => {
  running = false;
  sync();
});
document.addEventListener('visibilitychange', sync);
draw(frame.valueAsNumber);
sync();

if ('IntersectionObserver' in window) {
  const hero = document.querySelector('.hero');
  const observer = new IntersectionObserver(entries => {
    for (const entry of entries) {
      if (entry.target === cycle) {
        cycleVisible = entry.isIntersecting;
        syncCycle();
      } else if (entry.target === searchCat) {
        scanning = entry.isIntersecting;
        syncScan();
      } else if (entry.target === hero) {
        visible = entry.isIntersecting;
        sync();
      } else {
        entry.target.classList.toggle('in-view', entry.isIntersecting);
        if (entry.isIntersecting && !entry.target.matches('.diagram')) observer.unobserve(entry.target);
      }
    }
  });
  observer.observe(hero);
  observer.observe(cycle);
  observer.observe(searchCat);
  document.querySelectorAll('.feature, .loop, .node, .diagram, .cta-cat').forEach(el => observer.observe(el));
}
