import { publicApi } from './http'
import type { Schema } from './types'

export const accounts = {
  async signUp(input: Schema<'UserCreateModel'>) { await publicApi.post('/auth/signup', input) },
  async resend(input: Schema<'ResendVerificationModel'>) { await publicApi.post('/auth/resend-verification', input) },
  async verify(token: string) { await publicApi.get('/auth/verify/' + encodeURIComponent(token)) },
  async requestReset(input: Schema<'PasswordResetRequestModel'>) { await publicApi.post('/auth/password-reset-request', input) },
  async reset(token: string, input: Schema<'PasswordResetConfirmModel'>) {
    await publicApi.post('/auth/password-reset-confirm/' + encodeURIComponent(token), input)
  },
}
