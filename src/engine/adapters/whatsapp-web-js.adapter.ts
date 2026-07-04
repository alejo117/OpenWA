import { EventEmitter } from 'events';
import { promises as fsp } from 'fs';
import { Client, LocalAuth, Message, MessageMedia, Poll } from 'whatsapp-web.js';
import * as qrcode from 'qrcode';
import * as path from 'path';
import {
  IWhatsAppEngine,
  EngineStatus,
  EngineEventCallbacks,
  MessageResult,
  MediaInput,
  IncomingMessage,
  Contact,
  Group,
  GroupInfo,
  GroupParticipant,
  LocationInput,
  PollInput,
  ContactCard,
  MessageReaction,
  Label,
  Channel,
  ChannelMessage,
  Status,
  TextStatusOptions,
  StatusResult,
  Catalog,
  Product,
  ProductQueryOptions,
  PaginatedProducts,
} from '../interfaces/whatsapp-engine.interface';
import { createLogger } from '../../common/services/logger.service';
import {
  GroupChat,
  MessageWithReactions,
  BusinessClient,
  WwjsChannelData,
  GroupCreateResult,
} from '../types/whatsapp-web-js.types';

export interface WhatsAppWebJsConfig {
  sessionId: string;
  sessionDataPath: string;
  puppeteer?: {
    headless?: boolean;
    args?: string[];
    executablePath?: string;
  };
  // Phase 3: Proxy per session
  proxy?: {
    url: string;
    type: 'http' | 'https' | 'socks4' | 'socks5';
  };
}

/** Forma mínima del objeto Reaction de whatsapp-web.js que usamos. */
interface WwjsReaction {
  /** Clave del mensaje al que se reaccionó. */
  msgId?: { _serialized?: string; remote?: string };
  /** Clave de la propia reacción (fromMe indica si es nuestra). */
  id?: { fromMe?: boolean };
  /** Emoji; cadena vacía cuando se retira la reacción. */
  reaction?: string;
  senderId?: string;
  timestamp?: number;
}

export class WhatsAppWebJsAdapter extends EventEmitter implements IWhatsAppEngine {
  // whatsapp-web.js a veces se queda "authenticating" para siempre (cache web
  // corrupta tras una actualización de WhatsApp Web): emite 'authenticated' pero
  // nunca 'ready'. Si seguimos en ese estado pasado este umbral, el adapter se
  // auto-repara solo (ver recoverFromStuckAuth).
  private static readonly AUTH_STUCK_TIMEOUT_MS = 60_000;
  // Reintentos de auto-rescate antes de rendirse y caer a la reconexión normal.
  private static readonly MAX_AUTH_RECOVERIES = 2;

  private client: Client | null = null;
  private status: EngineStatus = EngineStatus.DISCONNECTED;
  private qrCode: string | null = null;
  private phoneNumber: string | null = null;
  private pushName: string | null = null;
  private callbacks: EngineEventCallbacks = {};
  // Temporizador anti-atasco de la fase de autenticación.
  private authStuckTimer: NodeJS.Timeout | null = null;
  private authRecoveries = 0;
  // Se marca al hacer stop/destroy para que un rescate en curso no relance el
  // cliente después de que alguien lo apagó a propósito.
  private destroyed = false;

  constructor(private readonly config: WhatsAppWebJsConfig) {
    super();
  }

  private readonly logger = createLogger('WhatsAppWebJsAdapter');

  async initialize(callbacks: EngineEventCallbacks): Promise<void> {
    this.callbacks = callbacks;
    this.authRecoveries = 0;
    this.destroyed = false;
    await this.launchClient();
  }

  /**
   * Crea el cliente de whatsapp-web.js y arranca la conexión. Lo usan tanto el
   * arranque inicial como el auto-rescate (recoverFromStuckAuth).
   *
   * Importante: NO esperamos a que `client.initialize()` resuelva. Esa promesa
   * de whatsapp-web.js solo se cumple cuando la sesión llega a 'ready' (o falla),
   * lo que puede tardar minutos o no llegar nunca si se atasca autenticando. Si
   * la esperáramos, el `POST /sessions/:id/start` quedaría colgado y el cliente
   * HTTP (script de arranque / watchdog) reventaría por timeout. En vez de eso la
   * lanzamos en segundo plano: el estado lo conducen los eventos (qr/auth/ready)
   * y un fallo de arranque cae a FAILED + onDisconnected (dispara reconexión).
   */
  private async launchClient(): Promise<void> {
    this.setStatus(EngineStatus.INITIALIZING);

    // Build puppeteer args, including proxy if configured
    const puppeteerArgs = this.config.puppeteer?.args || [
      '--no-sandbox',
      '--disable-setuid-sandbox',
      '--disable-dev-shm-usage',
      '--disable-accelerated-2d-canvas',
      '--no-first-run',
      '--no-zygote',
      '--disable-gpu',
    ];

    // Add proxy configuration if provided
    if (this.config.proxy) {
      puppeteerArgs.push(`--proxy-server=${this.config.proxy.url}`);
      this.logger.log(
        `Using proxy: ${this.config.proxy.type}://${this.config.proxy.url.replace(/:[^:@]*@/, ':***@')}`,
      );
    }

    this.client = new Client({
      authStrategy: new LocalAuth({
        clientId: this.config.sessionId,
        dataPath: path.resolve(this.config.sessionDataPath),
      }),
      puppeteer: {
        headless: this.config.puppeteer?.headless ?? true,
        args: puppeteerArgs,
        ...(this.config.puppeteer?.executablePath
          ? { executablePath: this.config.puppeteer.executablePath }
          : {}),
      },
    });

    this.setupEventHandlers();

    // Fire-and-forget: ver el comentario del método. Los fallos de arranque
    // (puppeteer, etc.) se reportan vía estado/callbacks, no como rechazo aquí.
    void this.client.initialize().catch((error: unknown) => {
      this.logger.error('client.initialize() failed', String(error));
      this.setStatus(EngineStatus.FAILED);
      this.callbacks.onDisconnected?.(`initialize failed: ${String(error)}`);
    });
  }

  /**
   * Auto-rescate cuando la sesión se queda atascada en 'authenticating'.
   * Cierra el cliente colgado, borra SOLO la cache web (no la sesión/LocalAuth,
   * así que NO pide QR de nuevo) y relanza. Tras agotar los reintentos cae a
   * FAILED + onDisconnected para que actúe la reconexión normal del servicio.
   */
  private async recoverFromStuckAuth(): Promise<void> {
    this.authStuckTimer = null;
    if (this.destroyed || this.status === EngineStatus.READY) {
      return;
    }

    if (this.authRecoveries >= WhatsAppWebJsAdapter.MAX_AUTH_RECOVERIES) {
      this.logger.error(
        `Atascado en 'authenticating' tras ${this.authRecoveries} rescates; me rindo (FAILED). ` +
          'Cae a reconexión normal.',
      );
      this.setStatus(EngineStatus.FAILED);
      this.callbacks.onDisconnected?.('Stuck authenticating: auto-recovery exhausted');
      return;
    }

    this.authRecoveries++;
    this.logger.warn(
      `Atascado en 'authenticating' ~${Math.round(WhatsAppWebJsAdapter.AUTH_STUCK_TIMEOUT_MS / 1000)}s; ` +
        `auto-rescate ${this.authRecoveries}/${WhatsAppWebJsAdapter.MAX_AUTH_RECOVERIES} ` +
        '(cerrando cliente, limpiando cache web y relanzando)',
    );

    // 1) Cerrar el cliente colgado: libera puppeteer y desbloquea los archivos
    //    de cache para poder borrarlos.
    try {
      if (this.client) {
        await this.client.destroy();
      }
    } catch (error) {
      this.logger.warn('destroy durante el rescate falló (ignorado)', String(error));
    }
    this.client = null;

    // 2) Borrar la cache web (no toca la autenticación).
    await this.clearWebCache();

    if (this.destroyed) {
      return;
    }

    // 3) Relanzar.
    try {
      await this.launchClient();
    } catch (error) {
      this.logger.error('relanzar durante el rescate falló', String(error));
      this.setStatus(EngineStatus.FAILED);
      this.callbacks.onDisconnected?.(`recovery relaunch failed: ${String(error)}`);
    }
  }

  /**
   * Borra la cache web de whatsapp-web.js (.wwebjs_cache, la versión cacheada de
   * WhatsApp Web). NO borra la sesión (LocalAuth en sessionDataPath), por lo que
   * no obliga a reescanear el QR.
   */
  private async clearWebCache(): Promise<void> {
    const cacheDir = path.join(process.cwd(), '.wwebjs_cache');
    try {
      await fsp.rm(cacheDir, { recursive: true, force: true });
      this.logger.log(`Cache web limpiada: ${cacheDir}`);
    } catch (error) {
      this.logger.warn(`No se pudo limpiar la cache web (${cacheDir})`, String(error));
    }
  }

  /**
   * Arma/cancela el temporizador anti-atasco según el estado. Mientras estemos
   * en 'authenticating' corre una cuenta atrás; cualquier otro estado la cancela.
   */
  private manageAuthStuckTimer(status: EngineStatus): void {
    if (status === EngineStatus.AUTHENTICATING) {
      if (this.authStuckTimer) {
        clearTimeout(this.authStuckTimer);
      }
      this.authStuckTimer = setTimeout(() => {
        void this.recoverFromStuckAuth();
      }, WhatsAppWebJsAdapter.AUTH_STUCK_TIMEOUT_MS);
      return;
    }

    if (this.authStuckTimer) {
      clearTimeout(this.authStuckTimer);
      this.authStuckTimer = null;
    }
    if (status === EngineStatus.READY) {
      // Conectó bien: olvidar los rescates gastados para el próximo ciclo.
      this.authRecoveries = 0;
    }
  }

  private setupEventHandlers(): void {
    if (!this.client) return;

    // eslint-disable-next-line @typescript-eslint/no-misused-promises
    this.client.on('qr', async (qr: string) => {
      try {
        this.qrCode = await qrcode.toDataURL(qr);
        this.setStatus(EngineStatus.QR_READY);
        this.callbacks.onQRCode?.(this.qrCode);
      } catch (error) {
        this.logger.error('Error generating QR code', String(error));
      }
    });

    this.client.on('authenticated', () => {
      this.setStatus(EngineStatus.AUTHENTICATING);
      this.qrCode = null;
    });

    this.client.on('ready', () => {
      try {
        const info = this.client?.info;
        this.phoneNumber = info?.wid?.user || null;
        this.pushName = info?.pushname || null;
        this.setStatus(EngineStatus.READY);
        this.callbacks.onReady?.(this.phoneNumber || '', this.pushName || '');
      } catch (error) {
        this.logger.error('Error getting client info', String(error));
        this.setStatus(EngineStatus.READY);
        this.callbacks.onReady?.('', '');
      }
    });

    // eslint-disable-next-line @typescript-eslint/no-misused-promises
    this.client.on('message', async msg => {
      await this.handleIncomingMessage(msg);
    });

    // 'message' only fires for incoming messages; own messages (fromMe) only
    // fire 'message_create'. Handle fromMe here and skip incoming ones to
    // avoid processing them twice.
    // eslint-disable-next-line @typescript-eslint/no-misused-promises
    this.client.on('message_create', async msg => {
      if (msg.fromMe) {
        await this.handleIncomingMessage(msg);
      }
    });

    this.client.on('message_ack', (msg, ack) => {
      this.callbacks.onMessageAck?.(msg.id._serialized, ack);
    });

    // Reacciones: se emiten al añadir, cambiar o quitar una reacción. wwebjs no
    // las trae embebidas en los mensajes, así que se exponen como evento aparte.
    this.client.on('message_reaction', reaction => {
      this.handleReaction(reaction as unknown as WwjsReaction);
    });

    this.client.on('disconnected', reason => {
      this.setStatus(EngineStatus.DISCONNECTED);
      this.callbacks.onDisconnected?.(reason);
    });

    this.client.on('auth_failure', () => {
      this.setStatus(EngineStatus.FAILED);
      this.callbacks.onDisconnected?.('Authentication failed');
    });
  }

  private async handleIncomingMessage(msg: Message): Promise<void> {
    try {
      // For fromMe messages 'from' is the own jid and 'to' is the chat
      const chatId = msg.fromMe ? msg.to : msg.from;
      const incomingMessage: IncomingMessage = {
        id: msg.id._serialized,
        from: msg.from,
        to: msg.to,
        chatId,
        body: msg.body,
        type: msg.type,
        timestamp: msg.timestamp,
        fromMe: msg.fromMe,
        isGroup: chatId.endsWith('@g.us'),
        author: msg.author,
        notifyName: (msg as unknown as { _data?: { notifyName?: string } })._data?.notifyName,
      };

      // Handle media
      if (msg.hasMedia) {
        try {
          const media = await msg.downloadMedia();
          if (media) {
            incomingMessage.media = {
              mimetype: media.mimetype,
              filename: media.filename || undefined,
              data: media.data,
            };
          }
        } catch (error) {
          this.logger.error('Error downloading media', String(error));
        }
      }

      // Handle quoted message
      if (msg.hasQuotedMsg) {
        try {
          const quoted = await msg.getQuotedMessage();
          incomingMessage.quotedMessage = {
            id: quoted.id._serialized,
            body: quoted.body,
            type: String(quoted.type),
          };
          // Descargar la media citada cuando: (a) el mensaje es propio del
          // operador (fromMe) —registra audios/medias como trigger respondiéndolos,
          // "clau agrega trigger @x"; los audios no admiten caption—, o (b) el
          // citado es una IMAGEN, para que Clau pueda verla cuando alguien responde
          // a una foto y la menciona. Se evita descargar en cualquier otro reply
          // (audio/video/sticker de terceros) para no cargar media innecesaria.
          const quotedIsImage = String(quoted.type) === 'image';
          if (quoted.hasMedia && (msg.fromMe || quotedIsImage)) {
            try {
              const qmedia = await quoted.downloadMedia();
              if (qmedia) {
                incomingMessage.quotedMessage.media = {
                  mimetype: qmedia.mimetype,
                  filename: qmedia.filename || undefined,
                  data: qmedia.data,
                };
              }
            } catch (error) {
              this.logger.error('Error downloading quoted media', String(error));
            }
          }
        } catch (error) {
          this.logger.error('Error getting quoted message', String(error));
        }
      }

      this.callbacks.onMessage?.(incomingMessage);
    } catch (error) {
      this.logger.error('Error processing incoming message', String(error));
    }
  }

  private handleReaction(reaction: WwjsReaction): void {
    try {
      this.callbacks.onReaction?.({
        messageId: reaction.msgId?._serialized || '',
        chatId: reaction.msgId?.remote || '',
        emoji: reaction.reaction || '',
        senderId: reaction.senderId || '',
        fromMe: reaction.id?.fromMe ?? false,
        timestamp: reaction.timestamp || 0,
      });
    } catch (error) {
      this.logger.error('Error processing reaction', String(error));
    }
  }

  private setStatus(status: EngineStatus): void {
    this.status = status;
    this.manageAuthStuckTimer(status);
    this.callbacks.onStateChanged?.(status);
    this.emit('stateChanged', status);
  }

  async disconnect(): Promise<void> {
    // Apagado deliberado: cancela cualquier auto-rescate pendiente.
    this.destroyed = true;
    if (this.authStuckTimer) {
      clearTimeout(this.authStuckTimer);
      this.authStuckTimer = null;
    }
    if (this.client) {
      try {
        // Use destroy instead of logout to preserve session data
        // This allows reconnecting without needing to scan QR again
        await this.client.destroy();
      } catch (error) {
        this.logger.warn('Destroy client failed:', String(error));
        // Already destroyed or not initialized - ignore
      }
      this.client = null;
      this.setStatus(EngineStatus.DISCONNECTED);
    }
  }

  async logout(): Promise<void> {
    if (this.client) {
      try {
        // Logout clears session data - user will need to scan QR again
        await this.client.logout();
      } catch (error) {
        this.logger.warn('Logout failed:', String(error));
        // Fall back to destroy if logout fails
        try {
          await this.client.destroy();
        } catch (destroyError) {
          this.logger.warn('Client destroy also failed during logout fallback', String(destroyError));
        }
      }
      this.client = null;
      this.setStatus(EngineStatus.DISCONNECTED);
    }
  }

  async destroy(): Promise<void> {
    // Apagado deliberado: cancela cualquier auto-rescate pendiente.
    this.destroyed = true;
    if (this.authStuckTimer) {
      clearTimeout(this.authStuckTimer);
      this.authStuckTimer = null;
    }
    if (this.client) {
      await this.client.destroy();
      this.client = null;
      this.setStatus(EngineStatus.DISCONNECTED);
    }
  }

  getStatus(): EngineStatus {
    return this.status;
  }

  getQRCode(): string | null {
    return this.qrCode;
  }

  getPhoneNumber(): string | null {
    return this.phoneNumber;
  }

  getPushName(): string | null {
    return this.pushName;
  }

  async sendTextMessage(chatId: string, text: string, mentions?: string[]): Promise<MessageResult> {
    this.ensureReady();
    // whatsapp-web.js takes mentions as an array of JID strings; the text must
    // already contain the matching @<number> tokens for WhatsApp to render them.
    const options = mentions && mentions.length ? { mentions } : undefined;
    const msg = await this.client!.sendMessage(chatId, text, options);
    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async sendImageMessage(chatId: string, media: MediaInput): Promise<MessageResult> {
    return this.sendMediaMessage(chatId, media);
  }

  async sendVideoMessage(chatId: string, media: MediaInput): Promise<MessageResult> {
    return this.sendMediaMessage(chatId, media);
  }

  async sendAudioMessage(chatId: string, media: MediaInput): Promise<MessageResult> {
    return this.sendMediaMessage(chatId, media);
  }

  async sendDocumentMessage(chatId: string, media: MediaInput): Promise<MessageResult> {
    return this.sendMediaMessage(chatId, media);
  }

  private async sendMediaMessage(chatId: string, media: MediaInput): Promise<MessageResult> {
    this.ensureReady();

    let messageMedia: MessageMedia;

    if (typeof media.data === 'string') {
      if (media.data.startsWith('http://') || media.data.startsWith('https://')) {
        // URL
        messageMedia = await MessageMedia.fromUrl(media.data);
      } else {
        // Base64
        messageMedia = new MessageMedia(media.mimetype, media.data, media.filename);
      }
    } else {
      // Buffer
      messageMedia = new MessageMedia(media.mimetype, media.data.toString('base64'), media.filename);
    }

    const msg = await this.client!.sendMessage(chatId, messageMedia, {
      caption: media.caption,
      ...(media.quotedMessageId ? { quotedMessageId: media.quotedMessageId } : {}),
    });

    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async getContacts(): Promise<Contact[]> {
    this.ensureReady();
    const contacts = await this.client!.getContacts();

    return contacts.map(c => ({
      id: c.id._serialized,
      name: c.name || undefined,
      pushName: c.pushname || undefined,
      number: c.number,
      isMyContact: c.isMyContact,
      isBlocked: c.isBlocked,
    }));
  }

  async getContactById(contactId: string): Promise<Contact | null> {
    this.ensureReady();
    try {
      const contact = await this.client!.getContactById(contactId);
      return {
        id: contact.id._serialized,
        name: contact.name || undefined,
        pushName: contact.pushname || undefined,
        number: contact.number,
        isMyContact: contact.isMyContact,
        isBlocked: contact.isBlocked,
      };
    } catch (error) {
      this.logger.warn(`Failed to get contact: ${contactId}`, String(error));
      return null;
    }
  }

  async checkNumberExists(number: string): Promise<boolean> {
    this.ensureReady();
    const numberId = await this.client!.getNumberId(number);
    return numberId !== null;
  }

  async getGroups(): Promise<Group[]> {
    this.ensureReady();
    const chats = await this.client!.getChats();

    // Filter only group chats
    const groups = chats.filter(chat => chat.isGroup);

    return groups.map(g => {
      const groupChat = g as unknown as GroupChat;
      return {
        id: g.id._serialized,
        name: g.name,
        participantsCount: groupChat.participants?.length,
        isAdmin: groupChat.participants?.some(
          p => p.isAdmin && p.id._serialized === this.client?.info?.wid?._serialized,
        ),
      };
    });
  }

  // ============= Phase 3: Extended Messaging =============

  async sendLocationMessage(chatId: string, location: LocationInput): Promise<MessageResult> {
    this.ensureReady();
    // Import Location class dynamically from whatsapp-web.js
    const { Location } = await import('whatsapp-web.js');
    const loc = new Location(location.latitude, location.longitude, {
      name: location.description || '',
      address: location.address || '',
    });
    const msg = await this.client!.sendMessage(chatId, loc);
    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async sendContactMessage(chatId: string, contact: ContactCard): Promise<MessageResult> {
    this.ensureReady();
    // Create vCard format
    const vcard = [
      'BEGIN:VCARD',
      'VERSION:3.0',
      `FN:${contact.name}`,
      `TEL;type=CELL;type=VOICE;waid=${contact.number}:+${contact.number}`,
      'END:VCARD',
    ].join('\n');

    const msg = await this.client!.sendMessage(chatId, vcard, {
      parseVCards: true,
    });
    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async sendStickerMessage(chatId: string, media: MediaInput): Promise<MessageResult> {
    this.ensureReady();
    let messageMedia: MessageMedia;

    if (typeof media.data === 'string') {
      if (media.data.startsWith('http://') || media.data.startsWith('https://')) {
        messageMedia = await MessageMedia.fromUrl(media.data);
      } else {
        messageMedia = new MessageMedia(media.mimetype, media.data, media.filename);
      }
    } else {
      messageMedia = new MessageMedia(media.mimetype, media.data.toString('base64'), media.filename);
    }

    const msg = await this.client!.sendMessage(chatId, messageMedia, {
      sendMediaAsSticker: true,
    });
    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async sendPollMessage(chatId: string, poll: PollInput): Promise<MessageResult> {
    this.ensureReady();
    // Poll se importa dinámicamente igual que Location: solo se necesita aquí y
    // así evitamos cargarlo en cada arranque. whatsapp-web.js acepta entre 2 y
    // 12 opciones; el llamador (DTO + tool) ya valida ese rango.
    // `Poll` se importa estáticamente arriba (igual que Client/MessageMedia): el
    // `await import('whatsapp-web.js')` dejaba las clases en `.default` con el
    // transpilador en runtime, así que `Poll` salía undefined ("not a constructor").
    // El .d.ts marca `messageSecret` como requerido, pero en runtime es opcional
    // (solo se usa como ID de encuesta custom); casteamos al tipo del 3.er
    // parámetro del constructor para pasar solo allowMultipleAnswers.
    type PollSendOptions = ConstructorParameters<typeof Poll>[2];
    const pollOptions = { allowMultipleAnswers: poll.allowMultipleAnswers === true } as PollSendOptions;
    const msg = await this.client!.sendMessage(chatId, new Poll(poll.name, poll.options, pollOptions));
    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async replyToMessage(chatId: string, quotedMsgId: string, text: string, mentions?: string[]): Promise<MessageResult> {
    this.ensureReady();
    // Find the message to quote
    const chat = await this.client!.getChatById(chatId);
    const messages = await chat.fetchMessages({ limit: 100 });
    const quotedMsg = messages.find(m => m.id._serialized === quotedMsgId);

    if (!quotedMsg) {
      throw new Error(`Message ${quotedMsgId} not found`);
    }

    // Message.reply(content, chatId?, options?): mentions go in the options.
    const options = mentions && mentions.length ? { mentions } : undefined;
    const msg = await quotedMsg.reply(text, undefined, options);
    return {
      id: msg.id._serialized,
      timestamp: msg.timestamp,
    };
  }

  async forwardMessage(fromChatId: string, toChatId: string, messageId: string): Promise<MessageResult> {
    this.ensureReady();
    const chat = await this.client!.getChatById(fromChatId);
    const messages = await chat.fetchMessages({ limit: 100 });
    const msgToForward = messages.find(m => m.id._serialized === messageId);

    if (!msgToForward) {
      throw new Error(`Message ${messageId} not found`);
    }

    await msgToForward.forward(toChatId);
    // forward() returns void, so we generate a result based on original message
    return {
      id: `fwd_${messageId}`,
      timestamp: Date.now(),
    };
  }

  // ============= Phase 3: Group Management =============

  async getGroupInfo(groupId: string): Promise<GroupInfo | null> {
    this.ensureReady();
    try {
      const chat = await this.client!.getChatById(groupId);
      if (!chat.isGroup) {
        return null;
      }
      const groupChat = chat as unknown as GroupChat;
      const participants: GroupParticipant[] = (groupChat.participants || []).map(p => ({
        id: String(p.id._serialized),
        number: String(p.id.user),
        name: p.name ? String(p.name) : undefined,
        isAdmin: Boolean(p.isAdmin),
        isSuperAdmin: Boolean(p.isSuperAdmin),
      }));

      return {
        id: chat.id._serialized,
        name: chat.name,
        description: groupChat.description ? String(groupChat.description) : undefined,
        owner: groupChat.owner?._serialized ? String(groupChat.owner._serialized) : undefined,
        createdAt: groupChat.createdAt,
        participants,
        isReadOnly: Boolean(groupChat.isReadOnly),
        isAnnounce: Boolean(groupChat.isAnnounce),
      };
    } catch (error) {
      this.logger.warn(`Failed to get group: ${groupId}`, String(error));
      return null;
    }
  }

  async createGroup(name: string, participants: string[]): Promise<Group> {
    this.ensureReady();
    // Ensure participant IDs are in correct format
    const participantIds = participants.map(p => (p.includes('@') ? p : `${p}@c.us`));
    const result = await this.client!.createGroup(name, participantIds);

    const groupId = String((result as unknown as GroupCreateResult).gid._serialized);
    return {
      id: groupId,
      name: name,
      participantsCount: participants.length,
    };
  }

  async addParticipants(groupId: string, participants: string[]): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    const participantIds = participants.map(p => (p.includes('@') ? p : `${p}@c.us`));
    await (chat as unknown as GroupChat).addParticipants(participantIds);
  }

  async removeParticipants(groupId: string, participants: string[]): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    const participantIds = participants.map(p => (p.includes('@') ? p : `${p}@c.us`));
    await (chat as unknown as GroupChat).removeParticipants(participantIds);
  }

  async promoteParticipants(groupId: string, participants: string[]): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    const participantIds = participants.map(p => (p.includes('@') ? p : `${p}@c.us`));
    await (chat as unknown as GroupChat).promoteParticipants(participantIds);
  }

  async demoteParticipants(groupId: string, participants: string[]): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    const participantIds = participants.map(p => (p.includes('@') ? p : `${p}@c.us`));
    await (chat as unknown as GroupChat).demoteParticipants(participantIds);
  }

  async leaveGroup(groupId: string): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    await (chat as unknown as GroupChat).leave();
  }

  async setGroupSubject(groupId: string, subject: string): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    await (chat as unknown as GroupChat).setSubject(subject);
  }

  async setGroupDescription(groupId: string, description: string): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error('Chat is not a group');
    }
    await (chat as unknown as GroupChat).setDescription(description);
  }

  // Reactions (Phase 3)
  async reactToMessage(chatId: string, messageId: string, emoji: string): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(chatId);
    const messages = await chat.fetchMessages({ limit: 100 });
    const message = messages.find(m => m.id._serialized === messageId);
    if (!message) {
      throw new Error(`Message ${messageId} not found in chat ${chatId}`);
    }
    await (message as MessageWithReactions).react(emoji);
    this.logger.log(`Reacted to message ${messageId} with ${emoji || '(removed)'}`);
  }

  async getMessageReactions(chatId: string, messageId: string): Promise<MessageReaction[]> {
    this.ensureReady();
    const chat = await this.client!.getChatById(chatId);
    const messages = await chat.fetchMessages({ limit: 100 });
    const message = messages.find(m => m.id._serialized === messageId);
    if (!message) {
      throw new Error(`Message ${messageId} not found in chat ${chatId}`);
    }
    const msgWithReactions = message as MessageWithReactions;
    if (!msgWithReactions.hasReaction) {
      return [];
    }
    const reactions = await msgWithReactions.getReactions();
    if (!reactions) {
      return [];
    }
    // Map reactions to our interface format
    const result: MessageReaction[] = [];

    for (const r of reactions) {
      result.push({
        emoji: String(r.id),
        senders: (r.senders || []).map(s => ({
          senderId: String(s.senderId),
          emoji: String(s.reaction),
          timestamp: Number(s.timestamp),
        })),
      });
    }
    return result;
  }

  // Labels (Phase 3) - WhatsApp Business only
  async getLabels(): Promise<Label[]> {
    this.ensureReady();
    const labels = await (this.client as unknown as BusinessClient).getLabels();
    if (!labels) {
      return [];
    }

    return labels.map(label => ({
      id: String(label.id),
      name: String(label.name),
      hexColor: String(label.hexColor),
    }));
  }

  async getLabelById(labelId: string): Promise<Label | null> {
    this.ensureReady();
    const label = await (this.client as unknown as BusinessClient).getLabelById(labelId);
    if (!label) {
      return null;
    }
    return {
      id: String(label.id),
      name: String(label.name),
      hexColor: String(label.hexColor),
    };
  }

  async getChatLabels(chatId: string): Promise<Label[]> {
    this.ensureReady();
    const chat = await this.client!.getChatById(chatId);
    const labels = await (chat as unknown as GroupChat).getLabels();
    if (!labels) {
      return [];
    }

    return labels.map(label => ({
      id: String(label.id),
      name: String(label.name),
      hexColor: String(label.hexColor),
    }));
  }

  async addLabelToChat(chatId: string, labelId: string): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(chatId);
    await (chat as unknown as GroupChat).addLabel(labelId);
    this.logger.log(`Added label ${labelId} to chat ${chatId}`);
  }

  async removeLabelFromChat(chatId: string, labelId: string): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(chatId);
    await (chat as unknown as GroupChat).removeLabel(labelId);
    this.logger.log(`Removed label ${labelId} from chat ${chatId}`);
  }

  // Channels/Newsletter (Phase 3)
  async getSubscribedChannels(): Promise<Channel[]> {
    this.ensureReady();
    const channels = await (this.client as unknown as BusinessClient).getChannels();
    if (!channels) {
      return [];
    }
    return channels.map((ch: WwjsChannelData) => ({
      id: String(typeof ch.id === 'object' ? ch.id._serialized : ch.id),
      name: String(ch.name || ''),
      description: ch.description ? String(ch.description) : undefined,
      inviteCode: ch.inviteCode ? String(ch.inviteCode) : undefined,
      subscriberCount: ch.subscriberCount ? Number(ch.subscriberCount) : undefined,
      verified: ch.verified ? Boolean(ch.verified) : undefined,
    }));
  }

  async getChannelById(channelId: string): Promise<Channel | null> {
    this.ensureReady();
    try {
      const ch = await (this.client as unknown as BusinessClient).getChannelById(channelId);
      if (!ch) {
        return null;
      }
      return {
        id: String(typeof ch.id === 'object' ? ch.id._serialized : ch.id),
        name: String(ch.name || ''),
        description: ch.description ? String(ch.description) : undefined,
        inviteCode: ch.inviteCode ? String(ch.inviteCode) : undefined,
        subscriberCount: ch.subscriberCount ? Number(ch.subscriberCount) : undefined,
        verified: ch.verified ? Boolean(ch.verified) : undefined,
      };
    } catch (error) {
      this.logger.warn(`Failed to get channel: ${channelId}`, String(error));
      return null;
    }
  }

  async subscribeToChannel(inviteCode: string): Promise<Channel> {
    this.ensureReady();
    const ch = await (this.client as unknown as BusinessClient).subscribeToChannel(inviteCode);
    this.logger.log(`Subscribed to channel with invite code: ${inviteCode}`);
    return {
      id: String(typeof ch.id === 'object' ? ch.id._serialized : ch.id),
      name: String(ch.name || ''),
      description: ch.description ? String(ch.description) : undefined,
    };
  }

  async unsubscribeFromChannel(channelId: string): Promise<void> {
    this.ensureReady();
    await (this.client as unknown as BusinessClient).unsubscribeFromChannel(channelId);
    this.logger.log(`Unsubscribed from channel: ${channelId}`);
  }

  async getChannelMessages(channelId: string, limit: number = 50): Promise<ChannelMessage[]> {
    this.ensureReady();
    try {
      const ch = await (this.client as unknown as BusinessClient).getChannelById(channelId);
      if (!ch) {
        throw new Error(`Channel ${channelId} not found`);
      }
      const messages = await ch.fetchMessages({ limit });
      if (!messages) {
        return [];
      }
      return messages.map(msg => ({
        id: String(typeof msg.id === 'object' ? msg.id._serialized : msg.id),
        body: String(msg.body || ''),
        timestamp: Number(msg.timestamp),
        hasMedia: Boolean(msg.hasMedia),
        mediaUrl: msg.mediaUrl ? String(msg.mediaUrl) : undefined,
      }));
    } catch (error) {
      this.logger.error(`Failed to get channel messages: ${String(error)}`);
      return [];
    }
  }

  // ========== Gap Quick Wins Implementation ==========

  // Delete Message
  async deleteMessage(chatId: string, messageId: string, forEveryone: boolean = true): Promise<void> {
    this.ensureReady();
    const chat = await this.client!.getChatById(chatId);
    const messages = await chat.fetchMessages({ limit: 100 });
    const message = messages.find(m => m.id._serialized === messageId || m.id.id === messageId);
    if (!message) {
      throw new Error(`Message ${messageId} not found in chat ${chatId}`);
    }
    await message.delete(forEveryone);
    this.logger.log(`Deleted message ${messageId} from chat ${chatId} (forEveryone: ${forEveryone})`);
  }

  // Get Profile Picture
  async getProfilePicture(contactId: string): Promise<string | null> {
    this.ensureReady();
    try {
      const url = await this.client!.getProfilePicUrl(contactId);
      return url || null;
    } catch (error) {
      this.logger.warn(`Failed to get profile picture for ${contactId}: ${String(error)}`);
      return null;
    }
  }

  // Block Contact
  async blockContact(contactId: string): Promise<void> {
    this.ensureReady();
    const contact = await this.client!.getContactById(contactId);
    await contact.block();
    this.logger.log(`Blocked contact ${contactId}`);
  }

  // Unblock Contact
  async unblockContact(contactId: string): Promise<void> {
    this.ensureReady();
    const contact = await this.client!.getContactById(contactId);
    await contact.unblock();
    this.logger.log(`Unblocked contact ${contactId}`);
  }

  // Get Group Invite Code
  async getGroupInviteCode(groupId: string): Promise<string> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error(`${groupId} is not a group`);
    }
    const inviteCode = await (chat as unknown as GroupChat).getInviteCode();
    this.logger.log(`Got invite code for group ${groupId}`);
    return String(inviteCode);
  }

  // Revoke Group Invite Code
  async revokeGroupInviteCode(groupId: string): Promise<string> {
    this.ensureReady();
    const chat = await this.client!.getChatById(groupId);
    if (!chat.isGroup) {
      throw new Error(`${groupId} is not a group`);
    }
    const newCode = await (chat as unknown as GroupChat).revokeInvite();
    this.logger.log(`Revoked invite code for group ${groupId}, new code generated`);
    return String(newCode);
  }

  // ========== Status/Stories (Phase 3) ==========
  // Note: These are stub implementations - whatsapp-web.js has limited Status API support
  /* eslint-disable @typescript-eslint/require-await, @typescript-eslint/no-unused-vars */

  async getContactStatuses(): Promise<Status[]> {
    this.ensureReady();
    // whatsapp-web.js has limited Status API support
    // This is a stub that can be enhanced when the library adds support
    this.logger.warn('getContactStatuses not fully implemented in whatsapp-web.js');
    return [];
  }

  async getContactStatus(_contactId: string): Promise<Status[]> {
    this.ensureReady();
    this.logger.warn('getContactStatus not fully implemented in whatsapp-web.js');
    return [];
  }

  async postTextStatus(_text: string, _options?: TextStatusOptions): Promise<StatusResult> {
    this.ensureReady();
    // whatsapp-web.js doesn't have native status posting
    // This would require using the underlying WhatsApp Web API directly
    throw new Error('postTextStatus not yet implemented in whatsapp-web.js adapter');
  }

  async postImageStatus(_media: MediaInput, _caption?: string): Promise<StatusResult> {
    this.ensureReady();
    throw new Error('postImageStatus not yet implemented in whatsapp-web.js adapter');
  }

  async postVideoStatus(_media: MediaInput, _caption?: string): Promise<StatusResult> {
    this.ensureReady();
    throw new Error('postVideoStatus not yet implemented in whatsapp-web.js adapter');
  }

  async deleteStatus(_statusId: string): Promise<void> {
    this.ensureReady();
    throw new Error('deleteStatus not yet implemented in whatsapp-web.js adapter');
  }

  // ========== Catalog (Phase 3) ==========

  async getCatalog(): Promise<Catalog | null> {
    this.ensureReady();
    // whatsapp-web.js doesn't have native Catalog API support
    this.logger.warn('getCatalog not implemented in whatsapp-web.js adapter');
    return null;
  }

  async getProducts(_options?: ProductQueryOptions): Promise<PaginatedProducts> {
    this.ensureReady();
    this.logger.warn('getProducts not implemented in whatsapp-web.js adapter');
    return {
      products: [],
      pagination: { page: 1, limit: 20, total: 0, totalPages: 0 },
    };
  }

  async getProduct(_productId: string): Promise<Product | null> {
    this.ensureReady();
    this.logger.warn('getProduct not implemented in whatsapp-web.js adapter');
    return null;
  }

  async sendProduct(_chatId: string, _productId: string, _body?: string): Promise<MessageResult> {
    this.ensureReady();
    throw new Error('sendProduct not yet implemented in whatsapp-web.js adapter');
  }

  async sendCatalog(_chatId: string, _body?: string): Promise<MessageResult> {
    this.ensureReady();
    throw new Error('sendCatalog not yet implemented in whatsapp-web.js adapter');
  }

  /* eslint-enable @typescript-eslint/require-await, @typescript-eslint/no-unused-vars */

  private ensureReady(): void {
    if (this.status !== EngineStatus.READY || !this.client) {
      throw new Error('WhatsApp client is not ready');
    }
  }
}
