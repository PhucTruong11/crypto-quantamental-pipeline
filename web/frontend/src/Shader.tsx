import { useEffect, useRef } from 'react'

// A low-resolution full-screen triangle. CSS supplies the static fallback.
const fragment = `
precision highp float;
uniform float time, aspect, fluted;
uniform vec3 tint;
varying vec2 uv;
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
  gl_FragColor=vec4((a+b)*.85,1.);
}`

export function Shader({mode,accent,animated}:{mode:string;accent:string;animated:boolean}) {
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
    const reduce=matchMedia('(prefers-reduced-motion:reduce)')
    let frame=0, last=-1000
    const draw=(now:number)=>{
      if(animated&&!reduce.matches) frame=requestAnimationFrame(draw)
      if(now-last<32)return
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
      draw(animated&&!reduce.matches?performance.now():0)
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
  },[mode,accent,animated])
  return <canvas className="shader" aria-hidden="true" ref={host}/>
}
