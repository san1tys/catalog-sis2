# Сэмплер TCP-состояний внутри сетевого namespace контейнера (запускается через `docker exec -i C sh -c "$(cat tcp-sampler.sh)"`).
# Раз в секунду: TIME_WAIT (06), ESTABLISHED (01), всего сокетов из /proc/net/tcp и /proc/net/tcp6 + счётчики CPU всей VM из /proc/stat.
# Останов: touch /tmp/tcp-sampler.stop внутри контейнера. Один долгоживущий процесс, сам новых соединений не создаёт.
rm -f /tmp/tcp-sampler.stop
echo "ts_epoch,time_wait,established,total_tcp,cpu_user,cpu_nice,cpu_sys,cpu_idle,cpu_iowait,cpu_irq,cpu_softirq,cpu_steal"
while [ ! -e /tmp/tcp-sampler.stop ]; do
  set -- $(awk 'FNR>1{n++;c[$4]++} END{print c["06"]+0, c["01"]+0, n+0}' /proc/net/tcp /proc/net/tcp6 2>/dev/null)
  read -r _ u n s i w q sq st _ < /proc/stat
  echo "$(date +%s),$1,$2,$3,$u,$n,$s,$i,$w,$q,$sq,$st"
  sleep 1
done
