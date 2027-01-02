// Pointer capture, keyboard activation and drag state live for one graph.
export class GraphInteractions {
  drag = null;
  constructor({
    board,
    nodes,
    chooser,
    camera,
    manual,
    moveNode,
    select,
    offsets,
    position,
  }) {
    this.board = board;
    const mini = camera.mini;
    // Pointer clicks are handled on drag completion. Delegate keyboard
    // activation so a reused card never holds an obsolete render closure.
    nodes.onclick = (event) => {
      const node = event.target.closest(".node,.graph-handle");
      if (node && event.detail === 0) select(node.dataset.id, false);
    };
    board.addEventListener("pointerdown", (e) => {
      if (!camera.graph) return;
      if (
        e.button !== 0 ||
        this.drag ||
        e.target.closest(".zoom-strip,.marker,#minimap,.queue-control")
      )
        return;
      const node = e.target.closest(".node,.graph-handle"),
        id = node?.dataset.id;
      const delta = offsets.get(id) || { x: 0, y: 0 };
      this.drag = {
        node,
        id,
        dx: delta.x,
        dy: delta.y,
        x: camera.view.x,
        y: camera.view.y,
        sx: e.clientX,
        sy: e.clientY,
        pointer: e.pointerId,
        moved: false,
      };
      board.setPointerCapture(e.pointerId);
    });
    board.addEventListener("pointermove", (e) => {
      if (!this.drag || this.drag.pointer !== e.pointerId) return;
      const dx = e.clientX - this.drag.sx,
        dy = e.clientY - this.drag.sy;
      if (!this.drag.moved && Math.hypot(dx, dy) < 4) return;
      manual();
      this.drag.moved = true;
      board.classList.add("dragging");
      if (this.drag.node) {
        this.drag.node.classList.add("held");
        moveNode(
          this.drag.id,
          this.drag.dx + dx / camera.view.scale,
          this.drag.dy + dy / camera.view.scale,
        );
      } else {
        camera.pan(this.drag.x + dx, this.drag.y + dy);
      }
    });
    const finish = (e) => {
      if (!this.drag || this.drag.pointer !== e.pointerId) return;
      board.classList.remove("dragging");
      if (this.drag.node) {
        this.drag.node.classList.remove("held");
        if (this.drag.moved) {
          const p = position(this.drag.id);
          moveNode(
            this.drag.id,
            Math.round(p.x / 20) * 20 - p.homeX,
            Math.round(p.y / 20) * 20 - p.homeY,
          );
        } else if (e.type === "pointerup") select(this.drag.id, false);
      }
      this.drag = null;
    };
    for (const type of ["pointerup", "pointercancel", "lostpointercapture"])
      board.addEventListener(type, finish);
    board.addEventListener(
      "wheel",
      (e) => {
        if (chooser.contains(e.target)) return;
        e.preventDefault();
        const rect = board.getBoundingClientRect();
        manual();
        camera.zoom(
          e.deltaY > 0 ? 0.88 : 1 / 0.88,
          e.clientX - rect.left,
          e.clientY - rect.top,
        );
      },
      { passive: false },
    );
    board.onkeydown = (e) => {
      if (chooser.contains(e.target)) return;
      const delta = {
        ArrowLeft: [-20, 0],
        ArrowRight: [20, 0],
        ArrowUp: [0, -20],
        ArrowDown: [0, 20],
      }[e.key];
      if (!delta) return;
      e.preventDefault();
      manual();
      const id = e.target.closest(".node,.graph-handle")?.dataset.id;
      if (id) {
        const previous = offsets.get(id) || { x: 0, y: 0 };
        moveNode(id, previous.x + delta[0], previous.y + delta[1]);
      } else {
        camera.pan(camera.view.x - delta[0] * 3, camera.view.y - delta[1] * 3);
      }
    };
    const seek = (e) => {
      manual();
      camera.seek(e);
    };
    mini.onpointerdown = (e) => {
      mini.setPointerCapture(e.pointerId);
      seek(e);
    };
    mini.onpointermove = (e) => {
      if (mini.hasPointerCapture(e.pointerId)) seek(e);
    };
  }
  cancel() {
    if (!this.drag) return;
    const { pointer, node } = this.drag;
    this.drag = null;
    this.board.classList.remove("dragging");
    node?.classList.remove("held");
    if (this.board.hasPointerCapture(pointer))
      this.board.releasePointerCapture(pointer);
  }
}
