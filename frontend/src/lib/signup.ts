import axios from 'axios'
import type { Schema } from '../api/types'

export type SignupInput = Schema<'UserCreateModel'>
type Field = keyof SignupInput
export type SignupFeedback = { field?: Field; message: string }

function validName(value: string) {
  return value.length > 0 && [...value].length <= 25
}

export function signupIssue(input: SignupInput): SignupFeedback | undefined {
  if (!validName(input.first_name)) return { field: 'first_name', message: '请输入名，最多 25 个字符。' }
  if (!validName(input.last_name)) return { field: 'last_name', message: '请输入姓，最多 25 个字符。' }
  if (!/^[a-z0-9_]{1,8}$/i.test(input.username)) return { field: 'username', message: '用户名须为 1–8 位字母、数字或下划线。' }
  if (input.email.length > 254 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(input.email)) {
    return { field: 'email', message: '请输入有效的邮箱地址。' }
  }
  const password = input.password
  if ([...password].length < 8 || !password.trim() || password.includes('\0') || new TextEncoder().encode(password).length > 72) {
    return { field: 'password', message: '密码至少 8 个字符且最多 72 个 UTF-8 字节，并须包含非空白字符。' }
  }
}

const fieldLabels: Record<Field, string> = {
  first_name: '名', last_name: '姓', username: '用户名', email: '邮箱', password: '密码',
}

export function signupServerIssue(error: unknown): SignupFeedback | undefined {
  if (!axios.isAxiosError(error)) return
  const status = error.response?.status
  if (status !== 400 && status !== 422) return
  const detail: unknown = error.response?.data?.detail
  if (Array.isArray(detail)) {
    for (const issue of detail) {
      const field: unknown = issue?.loc?.[1]
      if (issue?.loc?.[0] === 'body' && typeof field === 'string' && Object.hasOwn(fieldLabels, field)) {
        return { field: field as Field, message: '请检查' + fieldLabels[field as Field] + '是否符合要求。' }
      }
    }
  }
  return { message: '请检查注册资料后重新提交。' }
}
