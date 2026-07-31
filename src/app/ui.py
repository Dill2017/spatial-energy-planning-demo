"""Single-page UI for the Site-Suitability Explorer (deck.gl + vanilla JS)."""

INDEX_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Site-Suitability Explorer</title>
<link href="https://unpkg.com/maplibre-gl@3.6.2/dist/maplibre-gl.css" rel="stylesheet"/>
<script src="https://unpkg.com/maplibre-gl@3.6.2/dist/maplibre-gl.js"></script>
<script src="https://unpkg.com/deck.gl@8.9.35/dist.min.js"></script>
<script src="https://unpkg.com/h3-js@4.1.0/dist/h3-js.umd.js"></script>
<style>
  :root{--coral:#FF5F46;--navy:#1B3139;--oat:#F9F7F4;--panel:#fff;--line:#E2E0DA;--slate:#618794;--maroon:#98102A}
  *{box-sizing:border-box;margin:0;padding:0}
  html,body{height:100%;font-family:'DM Sans',system-ui,-apple-system,'Segoe UI',Roboto,sans-serif;color:var(--navy);background:var(--oat)}
  #map{position:absolute;inset:0}
  .panel{position:absolute;top:20px;left:20px;width:340px;background:var(--panel);border-radius:20px;box-shadow:0 16px 44px rgba(27,49,57,.18);padding:22px 22px 18px;z-index:5}
  .eyebrow{font-size:12px;letter-spacing:.14em;text-transform:uppercase;color:var(--coral);font-weight:700}
  h1{font-size:22px;margin:6px 0 2px;letter-spacing:-.01em}
  .sub{font-size:13px;color:var(--slate);line-height:1.4;margin-bottom:16px}
  .slider{margin:14px 0}
  .slider label{display:flex;justify-content:space-between;font-size:13.5px;font-weight:600;margin-bottom:4px}
  .slider label span{color:var(--coral)}
  input[type=range]{width:100%;accent-color:var(--coral)}
  .row{display:flex;gap:10px;margin-top:8px;align-items:center}
  .row .minlbl{font-size:12.5px;color:var(--slate);white-space:nowrap}
  button{font-family:inherit;font-weight:600;border:0;border-radius:999px;cursor:pointer;padding:10px 16px;font-size:13.5px}
  .primary{background:var(--coral);color:#fff}
  .ghost{background:var(--oat);color:var(--navy);border:1px solid var(--line)}
  .stat{display:flex;gap:16px;margin-top:14px;padding-top:14px;border-top:1px solid var(--line)}
  .stat div .n{font-size:22px;font-weight:800;color:var(--navy)}
  .stat div .l{font-size:11px;color:var(--slate);text-transform:uppercase;letter-spacing:.06em}
  .legend{position:absolute;bottom:20px;left:20px;background:var(--panel);border-radius:14px;box-shadow:0 8px 24px rgba(27,49,57,.14);padding:12px 16px;z-index:5;font-size:12px}
  .legend .bar{height:10px;width:220px;border-radius:6px;background:linear-gradient(90deg,#3A4A52,#2272B4,#00A972,#FFAB00,#FF5F46);margin:6px 0}
  .legend .ends{display:flex;justify-content:space-between;color:var(--slate)}
  .toast{position:absolute;top:20px;right:20px;background:var(--navy);color:#fff;padding:12px 18px;border-radius:12px;z-index:9;font-size:14px;opacity:0;transition:opacity .3s;box-shadow:0 8px 24px rgba(0,0,0,.3)}
  .toast[data-show]{opacity:1}
  .tip{font-size:12px;color:var(--slate);margin-top:10px;line-height:1.4}
  .selbadge{display:inline-block;background:var(--coral);color:#fff;border-radius:999px;padding:1px 9px;font-size:12px;font-weight:700;margin-left:6px}
</style>
</head>
<body>
<div id="map"></div>
<div class="panel">
  <div class="eyebrow">Strategic Spatial Energy Planning</div>
  <h1>Site-Suitability Explorer</h1>
  <div class="sub">Where should the next wind sites go? Tune what "good" means — the hex mesh re-ranks live over your governed data.</div>

  <div class="slider"><label>Wind resource <span id="vr">50%</span></label><input id="wr" type="range" min="0" max="100" value="50"/></div>
  <div class="slider"><label>Grid proximity <span id="vg">30%</span></label><input id="wg" type="range" min="0" max="100" value="30"/></div>
  <div class="slider"><label>Headroom (low saturation) <span id="vh">20%</span></label><input id="wh" type="range" min="0" max="100" value="20"/></div>

  <div class="row">
    <span class="minlbl">Min score</span>
    <input id="minscore" type="range" min="0" max="100" value="0" style="flex:1"/>
    <span class="minlbl" id="minval">0</span>
  </div>

  <div class="stat">
    <div><div class="n" id="stCells">–</div><div class="l">cells shown</div></div>
    <div><div class="n" id="stTop">–</div><div class="l">top score</div></div>
    <div><div class="n" id="stSel">0</div><div class="l">selected</div></div>
  </div>

  <div class="row" style="margin-top:16px">
    <button class="primary" id="save">Save shortlist<span class="selbadge" id="selBadge" style="display:none">0</span></button>
    <button class="ghost" id="clear">Clear</button>
  </div>
  <div class="tip">Click hexes to select. "Save shortlist" writes them back to <b>candidate_sites</b> in Unity Catalog.</div>
</div>

<div class="legend">
  <div>Suitability score</div>
  <div class="bar"></div>
  <div class="ends"><span>low</span><span>high</span></div>
</div>
<div class="toast" id="toast"></div>

<script>
const {DeckGL, GeoJsonLayer} = deck;
let CELLS = [], SELECTED = new Set();

function color(score){
  // 0..100 -> dark slate → blue → green → amber → coral
  const stops=[[58,74,82],[34,114,180],[0,169,114],[255,171,0],[255,95,70]];
  const t=Math.max(0,Math.min(1,score/100))*(stops.length-1);
  const i=Math.floor(t), f=t-i, a=stops[i], b=stops[Math.min(i+1,stops.length-1)];
  return [Math.round(a[0]+(b[0]-a[0])*f),Math.round(a[1]+(b[1]-a[1])*f),Math.round(a[2]+(b[2]-a[2])*f)];
}

const {MapboxOverlay} = deck;

// MapLibre GL renders the actual basemap (CARTO Positron style, no token needed);
// deck.gl rides on top as an interleaved overlay so the hexes sit over real geography.
const map = new maplibregl.Map({
  container:'map',
  style:'https://basemaps.cartocdn.com/gl/positron-gl-style/style.json',
  center:[-2.5, 54.2], zoom:5.1
});
map.addControl(new maplibregl.NavigationControl({showCompass:false}), 'bottom-right');

const overlay = new MapboxOverlay({
  interleaved:true,
  layers:[],
  getTooltip:({object})=>object&&{html:`<div style="font:13px DM Sans,sans-serif;padding:4px 6px"><b>Score ${object.properties.score}</b><br/>wind ${object.properties.wind} m/s</div>`}
});
map.on('load', ()=>{ map.addControl(overlay); refresh(); });

function render(){
  const fc={type:'FeatureCollection',features:CELLS.map(c=>({
    type:'Feature',
    geometry:JSON.parse(c.geojson),
    properties:{h3_id:c.h3_id, score:c.score, wind:c.wind_speed_100m}
  }))};
  const layer=new GeoJsonLayer({
    id:'hex', data:fc, pickable:true, stroked:true, filled:true,
    getFillColor:f=>{const c=color(f.properties.score);return SELECTED.has(f.properties.h3_id)?[255,54,33,235]:[...c,170];},
    getLineColor:f=>SELECTED.has(f.properties.h3_id)?[255,54,33,255]:[255,255,255,90],
    getLineWidth:f=>SELECTED.has(f.properties.h3_id)?3:1, lineWidthUnits:'pixels',
    updateTriggers:{getFillColor:[...SELECTED],getLineColor:[...SELECTED],getLineWidth:[...SELECTED]},
    onClick:info=>{if(info.object){const id=info.object.properties.h3_id;
      SELECTED.has(id)?SELECTED.delete(id):SELECTED.add(id);updateSel();render();}}
  });
  overlay.setProps({layers:[layer]});
}

function updateSel(){
  document.getElementById('stSel').textContent=SELECTED.size;
  const b=document.getElementById('selBadge');
  b.textContent=SELECTED.size; b.style.display=SELECTED.size?'inline-block':'none';
}

async function refresh(){
  const wr=+wrEl.value, wg=+wgEl.value, wh=+whEl.value, ms=+msEl.value;
  const q=`/api/suitability?w_resource=${wr}&w_grid=${wg}&w_headroom=${wh}&min_score=${ms}`;
  const r=await fetch(q); const d=await r.json();
  CELLS=d.cells||[];
  document.getElementById('stCells').textContent=CELLS.length;
  document.getElementById('stTop').textContent=CELLS.length?CELLS[0].score:'–';
  render();
}

const wrEl=document.getElementById('wr'),wgEl=document.getElementById('wg'),whEl=document.getElementById('wh'),msEl=document.getElementById('minscore');
function pct(){const t=(+wrEl.value)+(+wgEl.value)+(+whEl.value)||1;
  vr.textContent=Math.round(100*wrEl.value/t)+'%';vg.textContent=Math.round(100*wgEl.value/t)+'%';vh.textContent=Math.round(100*whEl.value/t)+'%';}
let deb;
function onChange(){pct();document.getElementById('minval').textContent=msEl.value;clearTimeout(deb);deb=setTimeout(refresh,180);}
[wrEl,wgEl,whEl,msEl].forEach(e=>e.addEventListener('input',onChange));

function toast(msg){const t=document.getElementById('toast');t.textContent=msg;t.setAttribute('data-show','');setTimeout(()=>t.removeAttribute('data-show'),2600);}

document.getElementById('save').onclick=async()=>{
  if(!SELECTED.size){toast('Select some hexes first');return;}
  const r=await fetch('/api/shortlist',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({h3_ids:[...SELECTED],note:'shortlisted via Site-Suitability Explorer'})});
  const d=await r.json(); toast(`Saved ${d.saved} sites to candidate_sites ✓`);
};
document.getElementById('clear').onclick=()=>{SELECTED.clear();updateSel();render();};

// Initialise slider labels; the first data refresh is triggered by map 'load'.
pct();
</script>
</body>
</html>
"""
