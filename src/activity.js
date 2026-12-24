export function addMonths(time, months) {
  const date = new Date(time)
  const day = date.getDate()
  date.setDate(1)
  date.setMonth(date.getMonth() + months)
  const end = new Date(date)
  end.setMonth(end.getMonth() + 1, 0)
  date.setDate(Math.min(day, end.getDate()))
  return date.getTime()
}

export function cliStatus(lastMessage, options, now) {
  if (!Number.isFinite(lastMessage)) return {}
  if (options.cliArchiveMonths != null && addMonths(lastMessage, options.cliArchiveMonths) < now) {
    return { archived: now }
  }
  if (options.cliSettleHours != null && now - lastMessage >= options.cliSettleHours * 3600000) {
    return { settled: lastMessage }
  }
  return {}
}

export function targetStatus(session, options, now, messages = []) {
  const archived = session.archived
  if (session.exec && options.exec === 'archive') return { archived: archived ?? session.updated }
  if (archived == null) {
    const lastMessage = messages.at(-1)
    if (!session.cli || !lastMessage || lastMessage.undated || !Number.isFinite(lastMessage.time)) return {}
    const last = messages.reduce(
      (time, message) => Number.isFinite(message.time) ? Math.max(time, message.time) : time,
      -Infinity
    )
    return cliStatus(last, options, now)
  }
  if (options.activateSince != null) {
    return archived >= options.activateSince ? { archived: null } : { archived }
  }
  if (options.settleMonths != null) {
    const activity = session.lastActivity ?? session.updated
    if (addMonths(activity, options.settleMonths) < now) return { archived }
    return { archived: null, settled: activity }
  }
  return { archived: null, settled: archived }
}
