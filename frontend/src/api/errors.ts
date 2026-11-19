import axios from 'axios'

const errorText: Record<string, string> = {
  invalid_email_or_password: '邮箱或密码不正确。',
  account_not_verified: '请先验证邮箱后再登录。',
  user_exists: '该邮箱或用户名已经注册。',
  invalid_email_token: '此链接已过期或失效，请重新申请。',
  authentication_unavailable: '认证服务暂不可用，请稍后再试。',
  verification_unavailable: '邮件服务暂不可用，可稍后重发验证邮件。',
  insufficient_permissions: '你没有执行此操作的权限。',
  book_not_found: '这本书已不存在。',
  book_has_listings: '该书目仍有关联商品，无法删除。',
  tag_exists: '该标签已存在。',
  listing_already_active: '这本书已有你发布的在售商品。',
  listing_inactive: '商品已下架。',
  listing_not_found: '商品不存在或已下架。',
  insufficient_stock: '库存不足，请重新查看库存或减少购买数量。',
  stock_limit_exceeded: '库存超过系统允许的范围。',
  self_purchase: '不能购买自己的商品。',
  idempotency_conflict: '该提交编号已用于其他订单，请重新确认。',
  order_state_conflict: '订单状态已变化，请刷新后查看。',
  order_expired: '订单已经过期。',
  order_not_found: '未找到该订单。',
}

export function describeError(error: unknown) {
  if (!axios.isAxiosError(error)) return { status: 0, code: '', message: '操作未完成，请稍后重试。' }
  const status = error.response?.status ?? 0
  const code = error.response?.data?.error_code as string | undefined ?? ''
  const retryAfter = Number(error.response?.headers['retry-after'])
  if (status === 429) {
    return { status, code, message: retryAfter > 0 ? `操作太频繁，请在 ${retryAfter} 秒后重试。` : '操作太频繁，请稍后重试。' }
  }
  const generic: Record<number, string> = {
    0: '连接失败或请求超时，请检查网络后重试。',
    401: '登录状态已失效，请重新登录。',
    403: '你没有访问此资源的权限。',
    404: '请求的资源不存在。',
    409: '资源状态已变化，请刷新后重试。',
    422: '输入内容不符合要求，请检查表单。',
    503: '服务暂不可用，请稍后重试。',
  }
  return { status, code, message: errorText[code] || generic[status] || '操作未完成，请稍后重试。' }
}
