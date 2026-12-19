// Client-side tag filtering for the post list on the home page.
// URL form: /?tag=python  (shareable, works with back/forward).
(function () {
  var items = Array.prototype.slice.call(document.querySelectorAll('.post-item'));
  var status = document.querySelector('.filter-status');
  if (!items.length) return;

  function tagsOf(el) {
    var raw = el.getAttribute('data-tags') || '';
    return raw ? raw.split('|') : [];
  }

  function apply(tag) {
    var shown = 0;
    items.forEach(function (item) {
      var match = !tag || tagsOf(item).indexOf(tag) !== -1;
      item.hidden = !match;
      if (match) shown++;
    });

    document.querySelectorAll('.tag[data-tag]').forEach(function (a) {
      a.classList.toggle('active', a.getAttribute('data-tag') === (tag || ''));
    });

    if (tag) {
      status.hidden = false;
      status.innerHTML = '';
      status.appendChild(document.createTextNode(
        shown + (shown === 1 ? ' post' : ' posts') + ' tagged #' + tag + ' · '));
      var clear = document.createElement('a');
      clear.href = location.pathname;
      clear.textContent = 'Show all';
      clear.setAttribute('data-tag', '');
      clear.className = 'clear';
      status.appendChild(clear);
    } else {
      status.hidden = true;
    }
  }

  function current() {
    return new URLSearchParams(location.search).get('tag') || '';
  }

  document.addEventListener('click', function (e) {
    var a = e.target.closest('a[data-tag]');
    if (!a || e.metaKey || e.ctrlKey || e.shiftKey) return;
    e.preventDefault();
    var tag = a.getAttribute('data-tag');
    var url = tag ? location.pathname + '?tag=' + encodeURIComponent(tag) : location.pathname;
    history.pushState(null, '', url);
    apply(tag);
    window.scrollTo({ top: 0, behavior: 'smooth' });
  });

  window.addEventListener('popstate', function () { apply(current()); });
  apply(current());
})();
