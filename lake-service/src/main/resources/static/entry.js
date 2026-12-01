// 落地页探测脚本：/ 只是入口页，真正的控制台在 ./ui/（由 bin/build-ui.sh 产出）。
//
// 逻辑单独放文件而不是写内联 <script>：服务端统一发 CSP script-src 'self'，
// 内联脚本会被浏览器拦掉，落地页就会永远停在「正在进入控制台…」。
fetch('./ui/index.html', { method: 'HEAD' })
  .then(function (response) {
    if (response.ok) {
      location.replace('./ui/')
    } else {
      showHint()
    }
  })
  .catch(showHint)

function showHint() {
  document.getElementById('loading').style.display = 'none'
  document.getElementById('hint').style.display = 'block'
}
