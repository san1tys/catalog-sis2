# Внутри контейнера PgBouncer: одна долгоживущая admin-сессия (unix-сокет), `SHOW POOLS` раз в секунду, строка пула catalog с меткой времени.
# Пароль берётся из окружения (PGPASSWORD), не печатается. Останов: pkill psql.
echo "ts_epoch,database,user,cl_active,cl_waiting,cl_active_cancel_req,cl_waiting_cancel_req,sv_active,sv_active_cancel,sv_being_canceled,sv_idle,sv_used,sv_tested,sv_login,maxwait,maxwait_us,pool_mode"
printf '%s\n' '\pset format unaligned' '\pset tuples_only on' '\pset fieldsep ,' 'SHOW POOLS;' '\watch 1' |
  psql -h /tmp -p 6432 -U catalog -d pgbouncer -q 2>/dev/null |
  while IFS= read -r l; do case "$l" in catalog,*) echo "$(date +%s),$l";; esac; done
