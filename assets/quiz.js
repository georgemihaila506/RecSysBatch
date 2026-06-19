/* RSSDispatcher course — reusable quiz widget.
 *
 * Usage in a lesson: add markup, then call Quiz.mount().
 *
 *   <div class="quiz" data-quiz>
 *     <p class="q">Question text?</p>
 *     <button data-correct>Right answer</button>
 *     <button>Wrong answer</button>
 *     <p class="feedback" data-when-right>Why it's right.</p>
 *     <p class="feedback" data-when-wrong>Nudge toward the right idea.</p>
 *   </div>
 *
 * The widget gives immediate feedback (the tight loop), keeps the question
 * answerable again, and never reveals the answer through button order —
 * shuffle is on by default.
 */
(function () {
  function shuffle(nodes) {
    for (let i = nodes.length - 1; i > 0; i--) {
      const j = Math.floor(Math.random() * (i + 1));
      nodes[i].parentNode.insertBefore(nodes[j], nodes[i].nextSibling);
    }
  }

  function mount(root) {
    (root || document).querySelectorAll('[data-quiz]').forEach((q) => {
      const buttons = Array.from(q.querySelectorAll('button'));
      const right = q.querySelector('[data-when-right]');
      const wrong = q.querySelector('[data-when-wrong]');
      [right, wrong].forEach((el) => el && (el.style.display = 'none'));
      shuffle(buttons);

      buttons.forEach((btn) => {
        btn.addEventListener('click', () => {
          const ok = btn.hasAttribute('data-correct');
          buttons.forEach((b) => {
            b.classList.remove('picked-right', 'picked-wrong');
            b.disabled = false;
          });
          btn.classList.add(ok ? 'picked-right' : 'picked-wrong');
          if (right) right.style.display = ok ? 'block' : 'none';
          if (wrong) wrong.style.display = ok ? 'none' : 'block';
        });
      });
    });
  }

  window.Quiz = { mount };
  document.addEventListener('DOMContentLoaded', () => mount(document));
})();
