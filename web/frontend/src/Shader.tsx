import { useEffect, useRef } from 'react'

// A low-resolution full-screen triangle. CSS supplies the static fallback.
const fragment = `
precision highp float;
uniform float time, aspect, fluted, scene;
uniform vec3 tint;
varying vec2 uv;
float hash(vec2 p) {
  vec3 q=fract(p.xyx*vec3(.1031,.1030,.0973));
  q+=dot(q,q.yzx+33.33);
  return fract((q.x+q.y)*q.z);
}
float noise(vec2 p) {
  vec2 i=floor(p), f=fract(p);
  f=f*f*(3.-2.*f);
  return mix(mix(hash(i),hash(i+vec2(1,0)),f.x),
             mix(hash(i+vec2(0,1)),hash(i+1.),f.x),f.y);
}
vec3 eclipse(vec2 p,float t){
  vec2 d=p-vec2(.23*aspect,.20+.013*sin(t));
  float edge=length(d)-min(.24,.26*aspect);
  vec2 grid=(p+vec2(.003*t,0.))*37.;
  float id=hash(floor(grid));
  float stars=step(.66,id)*(1.-smoothstep(.0,.075,length(fract(grid)-vec2(fract(id*83.),fract(id*47.)))));
  float haze=noise(p*4.+t*.05)*exp(-abs(d.y-.38*d.x)*4.);
  vec3 space=vec3(.006,.009,.025)+vec3(.13,.16,.34)*haze+
    vec3(.73,.84,1.)*stars*(.68+.32*sin(50.*id+t*3.));
  float light=pow(max(0.,dot(normalize(d+1.e-5),vec2(-.8,.6))),6.);
  vec3 corona=mix(vec3(.37,.42,.94),tint,light);
  return mix(vec3(.012,.015,.036),space+corona*(.24+light)*exp(-max(edge,0.)*19.),smoothstep(-.002,.003,edge))
    +corona*(.58+light)*exp(-abs(edge)*380.);
}
vec3 seafoam(vec2 p,float t){
  vec2 q=vec2(p.x,p.y*1.7);
  float swell=noise(q*3.+vec2(.2*t,-.16*t));
  float chop=noise(q*12.+swell*2.+vec2(-.24*t,.25*t));
  float dist=p.y-.21+.16*p.x+.11*sin(p.x*4.+t)+.13*(swell-.5)+.045*(chop-.5);
  float bubbles=noise(q*92.+chop*4.+t*.48);
  float crest=exp(-abs(dist+.014*(bubbles-.5))*85.);
  float lace=smoothstep(.38,.79,bubbles*.6+chop*.4)*exp(-abs(dist-.023)*19.);
  vec3 water=mix(vec3(.002,.045,.109),vec3(.015,.42,.49),
    exp(-abs(dist)*4.)*(.32+.68*swell)*(.65+.35*chop));
  return water+vec3(.7,1.,.98)*(.53*crest+.86*lace)+.08*tint*exp(-abs(dist+.048)*88.);
}
void main(){
  vec2 p = uv;
  float phase = p.x * aspect * 156.;
  float ridge = sin(phase);
  p.x += fluted * (.012 * ridge + .008*cos(phase*2.));
  vec2 pos = (p-.5)*vec2(aspect,1.);
  float t = time * .24;
  float wave = sin(pos.x*3.2 + t) * .17 + .1*cos(t*1.2+pos.x*5.);
  float ribbon = pos.y-wave;
  float glow = exp(-3.7*length(pos-vec2(.43*sin(t),.2*cos(t))));
  vec3 a = tint * (.25*smoothstep(-.3,.3,ribbon)+.48*glow);
  vec3 b = tint.brg * .28 * exp(-abs(ribbon+.18)*5.);
  a += tint * (.13*exp(-abs(ribbon)*16.)+.06*exp(-abs(ribbon-.04)*30.));
  a *= 1. + fluted*(ridge*.19+.18*pow(max(0.,cos(phase)),10.));
  vec3 rgb=(a+b)*.85;
  if(scene==1.)rgb=eclipse(pos,t);
  if(scene==2.)rgb=seafoam(pos,t);
  float visibility=mix(.55*smoothstep(.55,1.,p.x),smoothstep(.22,.78,p.x),smoothstep(.5,1.1,aspect));
  if(scene>0.)rgb*=mix(.26,1.,visibility);
  gl_FragColor=vec4(rgb,1.);
}`

export function Shader({mode,theme,accent,animated}:{mode:string;theme:string;accent:string;animated:boolean}) {
  const host=useRef<HTMLCanvasElement>(null)
  useEffect(()=>{
    const canvas=host.current!
    const gl=canvas.getContext('webgl',{antialias:false,alpha:false,powerPreference:'low-power'})
    if(!gl)return
    const program=gl.createProgram()
    if(!program)return
    function attach(kind:number,source:string){
      const shader=gl!.createShader(kind)
      if(!shader)return
      gl!.shaderSource(shader,source)
      gl!.compileShader(shader)
      gl!.attachShader(program!,shader)
      gl!.deleteShader(shader)
    }
    attach(gl.VERTEX_SHADER,'attribute vec2 point; varying vec2 uv; void main(){uv=.5+.5*point;gl_Position=vec4(point,0.,1.);}')
    attach(gl.FRAGMENT_SHADER,fragment)
    gl.linkProgram(program)
    if(!gl.getProgramParameter(program,gl.LINK_STATUS)){gl.deleteProgram(program);return}
    gl.useProgram(program)
    const buffer=gl.createBuffer()
    gl.bindBuffer(gl.ARRAY_BUFFER,buffer)
    gl.bufferData(gl.ARRAY_BUFFER,new Float32Array([-1,-1,3,-1,-1,3]),gl.STATIC_DRAW)
    const point=gl.getAttribLocation(program,'point')
    gl.enableVertexAttribArray(point)
    gl.vertexAttribPointer(point,2,gl.FLOAT,false,0,0)
    const time=gl.getUniformLocation(program,'time')
    const ratio=gl.getUniformLocation(program,'aspect')
    const color=getComputedStyle(canvas).getPropertyValue('--gold').trim()
    gl.uniform3fv(gl.getUniformLocation(program,'tint'),[1,3,5].map(i=>parseInt(color.slice(i,i+2),16)/255))
    gl.uniform1f(gl.getUniformLocation(program,'fluted'),mode==='fluted'?1:0)
    gl.uniform1f(gl.getUniformLocation(program,'scene'),theme==='eclipse'?1:theme==='seafoam'?2:0)
    const reduce=matchMedia('(prefers-reduced-motion:reduce)')
    let frame=0, last=-1000
    const draw=(now:number)=>{
      if(animated&&!reduce.matches){
        frame=requestAnimationFrame(draw)
        if(now-last<32)return
      }else now=0
      last=now
      gl.uniform1f(time,now/1000)
      gl.drawArrays(gl.TRIANGLES,0,3)
    }
    const resize=()=>{
      cancelAnimationFrame(frame)
      canvas.width=Math.min(1080,innerWidth)
      canvas.height=Math.min(720,innerHeight)
      gl.viewport(0,0,canvas.width,canvas.height)
      gl.uniform1f(ratio,innerWidth/innerHeight)
      last=-1000
      draw(performance.now())
    }
    resize()
    window.addEventListener('resize',resize)
    reduce.addEventListener('change',resize)
    return ()=>{
      cancelAnimationFrame(frame)
      window.removeEventListener('resize',resize)
      reduce.removeEventListener('change',resize)
      gl.deleteBuffer(buffer)
      gl.deleteProgram(program)
    }
  },[mode,theme,accent,animated])
  return <canvas className="shader" aria-hidden="true" ref={host}/>
}
