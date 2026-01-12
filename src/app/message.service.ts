import { Injectable } from '@angular/core';
import { Observable, of } from 'rxjs';
import { map } from 'rxjs/operators';

@Injectable({ providedIn: 'root' })
export class MessageService {
  messages: string[] = [];

  add(message: string) {
    this.messages.push(message);
    // Ограничиваем количество сообщений
    if (this.messages.length > 10) {
      this.messages.shift();
    }
  }

  clear() {
    this.messages = [];
  }

  // Для демонстрации combineLatest
  getMessages(): Observable<string[]> {
    return of(this.messages);
  }

  // Для демонстрации map
  getMessageCount(): Observable<number> {
    return of(this.messages).pipe(
      map(messages => messages.length)
    );
  }

  // Для демонстрации filter
  getHeroMessages(): Observable<string[]> {
    return of(this.messages).pipe(
      map(messages => messages.filter(msg => msg.includes('Hero')))
    );
  }
}