(function () {
  var input = document.getElementById('address');
  var error = document.getElementById('error');
  try { input.value = localStorage.getItem('aleks-server') || ''; } catch (_) {}
  document.getElementById('form').addEventListener('submit', function (event) {
    event.preventDefault();
    var value = input.value.trim(), url;
    try {
      url = new URL(value);
      if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.username || url.password) throw new Error();
    } catch (_) { error.textContent = 'Укажите полный HTTP или HTTPS адрес.'; return; }
    try { localStorage.setItem('aleks-server', url.origin); } catch (_) {}
    window.location.href = url.origin + '/tv';
  });
  input.focus();
}());
