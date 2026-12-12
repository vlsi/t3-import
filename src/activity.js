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

export function targetStatus(session, options, now) {
  const archived = session.archived
  if (session.exec && options.exec === 'archive') return { archived: archived ?? session.updated }
  if (archived == null) return {}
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
