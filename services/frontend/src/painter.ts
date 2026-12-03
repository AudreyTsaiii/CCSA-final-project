import type { Point, StrokeFields } from './protocol.ts';

/** Stroke widths are pixels on the 512 x 512 reference canvas (contract `width`). */
export const REFERENCE_PX = 512;

/** Paints strokes (normalized 0..1 points) on a square canvas, sharp on HiDPI screens. */
export class Painter {
  #canvas: HTMLCanvasElement;
  #ctx: CanvasRenderingContext2D;
  #size = 0;

  constructor(canvas: HTMLCanvasElement) {
    this.#canvas = canvas;
    const ctx = canvas.getContext('2d');
    if (!ctx) throw new Error('canvas 2d not supported');
    this.#ctx = ctx;
  }

  /** Call when the element's CSS size changes. */
  resize(): void {
    const css = this.#canvas.getBoundingClientRect().width;
    const dpr = window.devicePixelRatio || 1;
    this.#size = Math.max(1, Math.round(css * dpr));
    this.#canvas.width = this.#size;
    this.#canvas.height = this.#size;
  }

  paint(strokes: readonly StrokeFields[], live: StrokeFields | null): void {
    const ctx = this.#ctx;
    ctx.clearRect(0, 0, this.#size, this.#size);
    for (const s of strokes) this.#stroke(s.points, s.color, s.width);
    if (live) this.#stroke(live.points, live.color, live.width);
  }

  #stroke(points: readonly Point[], color: string, width: number): void {
    if (points.length === 0) return;
    const ctx = this.#ctx;
    const k = this.#size;
    const w = Math.max(1, (width * k) / REFERENCE_PX);
    ctx.strokeStyle = color;
    ctx.fillStyle = color;
    ctx.lineWidth = w;
    ctx.lineCap = 'round';
    ctx.lineJoin = 'round';
    if (points.length === 1) {
      ctx.beginPath();
      ctx.arc(points[0][0] * k, points[0][1] * k, w / 2, 0, Math.PI * 2);
      ctx.fill();
      return;
    }
    ctx.beginPath();
    ctx.moveTo(points[0][0] * k, points[0][1] * k);
    for (let i = 1; i < points.length; i += 1) ctx.lineTo(points[i][0] * k, points[i][1] * k);
    ctx.stroke();
  }
}
