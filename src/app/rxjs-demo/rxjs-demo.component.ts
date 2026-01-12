import { Component, OnInit, OnDestroy } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { 
  Observable, Subscription, combineLatest, forkJoin, zip, 
  merge, concat, race, timer, of, from, interval 
} from 'rxjs';
import { 
  map, filter, tap, switchMap, mergeMap, concatMap, exhaustMap,
  debounceTime, throttleTime, distinctUntilChanged,
  catchError, retry, finalize, take, delay
} from 'rxjs/operators';
import { Hero } from '../hero';

// Создаем моковый сервис для демо, чтобы не мешать основному
class DemoHeroService {
  private demoHeroes: Hero[] = [
    { id: 11, name: 'Dr Nice' },
    { id: 12, name: 'Narco' },
    { id: 13, name: 'Bombasto' },
    { id: 14, name: 'Celeritas' },
    { id: 15, name: 'Magneta' },
    { id: 16, name: 'RubberMan' },
    { id: 17, name: 'Dynama' },
    { id: 18, name: 'Dr IQ' },
    { id: 19, name: 'Magma' },
    { id: 20, name: 'Tornado' }
  ];

  // 1. map - преобразование данных
  getHeroNames(): Observable<string[]> {
    return of(this.demoHeroes).pipe(
      map(heroes => heroes.map(hero => hero.name.toUpperCase())),
      delay(300)
    );
  }

  // 2. filter - фильтрация данных
  getStrongHeroes(minId: number = 15): Observable<Hero[]> {
    return of(this.demoHeroes).pipe(
      map(heroes => heroes.filter(hero => hero.id >= minId)),
      delay(300)
    );
  }

  // 3. switchMap - отмена предыдущего запроса при новом
  searchHeroes(term: string): Observable<Hero[]> {
    return of(this.demoHeroes).pipe(
      delay(100 + Math.random() * 200),
      map(heroes => heroes.filter(h => 
        h.name.toLowerCase().includes(term.toLowerCase())
      ))
    );
  }

  // 4. Демо-методы для остальных операторов
  getHeroes(): Observable<Hero[]> {
    return of(this.demoHeroes).pipe(delay(200));
  }

  simulateApiCall(data: any): Observable<string> {
    return of(`Processed: ${data}`).pipe(
      delay(300 + Math.random() * 200)
    );
  }
}

@Component({
  selector: 'app-rxjs-demo',
  standalone: true,
  imports: [CommonModule, FormsModule],
  templateUrl: './rxjs-demo.component.html',
  styleUrls: ['./rxjs-demo.component.css']
})
export class RxjsDemoComponent implements OnInit, OnDestroy {
  private subscriptions: Subscription = new Subscription();
  private demoService = new DemoHeroService();

  constructor() { }

  // Результаты демонстраций
  mapResult: string[] = [];
  filterResult: Hero[] = [];
  switchMapResult: string = '';
  mergeMapResult: string[] = [];
  concatMapResult: string[] = [];
  exhaustMapResult: string = '';
  debounceTimeResult: string[] = [];
  throttleTimeResult: number[] = [];
  distinctUntilChangedResult: string[] = [];
  catchErrorResult: string = '';
  retryResult: string = '';
  finalizeResult: string = '';
  combineLatestResult: any = null;
  forkJoinResult: any = null;
  zipResult: string[] = [];
  mergeResult: Hero[] = [];
  concatResult: Hero[] = [];
  raceResult: Hero | null = null;
  
  // Статусы
  isLoading = false;
  activeDemo: string | null = null;
  logs: string[] = [];

  ngOnInit(): void {
    this.log('RxJS Demo Component initialized');
  }

  // Демонстрация операторов

  // 1. map
  demoMap(): void {
    this.activeDemo = 'map';
    this.isLoading = true;
    this.mapResult = [];
    
    this.demoService.getHeroNames().pipe(
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: names => {
        this.mapResult = names;
        this.log(`✓ Map: Transformed ${names.length} hero names to uppercase`);
      }
    });
  }

  // 2. filter
  demoFilter(): void {
    this.activeDemo = 'filter';
    this.isLoading = true;
    this.filterResult = [];
    
    this.demoService.getStrongHeroes(15).pipe(
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: heroes => {
        this.filterResult = heroes;
        this.log(`✓ Filter: Found ${heroes.length} heroes with ID >= 15`);
      }
    });
  }

  // 3. switchMap
  demoSwitchMap(): void {
    this.activeDemo = 'switchMap';
    this.isLoading = true;
    this.switchMapResult = '';
    
    // Симуляция быстрого ввода поиска
    const searchTerms = ['a', 'ab', 'abc', 'abcd'];
    let index = 0;
    
    const sub = interval(80).pipe(
      take(searchTerms.length),
      map(() => searchTerms[index++]),
      switchMap(term => 
        this.demoService.searchHeroes(term).pipe(
          map(heroes => `Search "${term}": ${heroes.length} results`)
        )
      ),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.switchMapResult = result;
        this.log(`✓ SwitchMap: ${result} (отменяет предыдущие запросы)`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 4. mergeMap
  demoMergeMap(): void {
    this.activeDemo = 'mergeMap';
    this.isLoading = true;
    this.mergeMapResult = [];
    
    const sub = of([1, 2, 3]).pipe(
      mergeMap(numbers => 
        merge(...numbers.map(n => 
          of(`Item ${n} processed`).pipe(delay(n * 100))
        ))
      ),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.mergeMapResult.push(result);
        this.log(`✓ MergeMap: ${result} (параллельное выполнение)`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 5. concatMap
  demoConcatMap(): void {
    this.activeDemo = 'concatMap';
    this.isLoading = true;
    this.concatMapResult = [];
    
    const sub = from([1, 2, 3]).pipe(
      concatMap(n => 
        of(`Задача ${n} завершена`).pipe(
          delay(300),
          tap(() => this.log(`ConcatMap: Обрабатывается задача ${n}`))
        )
      ),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.concatMapResult.push(result);
      },
      complete: () => this.log('✓ ConcatMap: Все задачи выполнены последовательно')
    });
    
    this.subscriptions.add(sub);
  }

  // 6. exhaustMap
  demoExhaustMap(): void {
    this.activeDemo = 'exhaustMap';
    this.isLoading = true;
    this.exhaustMapResult = 'Первый запрос обрабатывается...';
    
    const sub = of('request').pipe(
      exhaustMap(() => 
        of('Запрос обработан').pipe(delay(1000))
      ),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.exhaustMapResult = result;
        this.log('✓ ExhaustMap: Первый запрос выполнен, остальные игнорированы');
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 7. debounceTime
  demoDebounceTime(): void {
    this.activeDemo = 'debounceTime';
    this.isLoading = true;
    this.debounceTimeResult = [];
    
    const sub = from(['a', 'ab', 'abc', 'abcd']).pipe(
      debounceTime(200),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: term => {
        this.debounceTimeResult.push(term);
        this.log(`✓ DebounceTime: "${term}" (ждал 200ms после ввода)`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 8. throttleTime
  demoThrottleTime(): void {
    this.activeDemo = 'throttleTime';
    this.isLoading = true;
    this.throttleTimeResult = [];
    
    const sub = interval(200).pipe(
      take(10),
      throttleTime(1000),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: count => {
        this.throttleTimeResult.push(count);
        this.log(`✓ ThrottleTime: Событие ${count} (макс. 1 в секунду)`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 9. distinctUntilChanged
  demoDistinctUntilChanged(): void {
    this.activeDemo = 'distinctUntilChanged';
    this.isLoading = true;
    this.distinctUntilChangedResult = [];
    
    const sub = from(['a', 'a', 'b', 'b', 'c', 'a', 'a']).pipe(
      distinctUntilChanged(),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: value => {
        this.distinctUntilChangedResult.push(value);
        this.log(`✓ DistinctUntilChanged: "${value}" (только при изменении)`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 10. catchError
  demoCatchError(): void {
    this.activeDemo = 'catchError';
    this.isLoading = true;
    this.catchErrorResult = '';
    
    const sub = of(null).pipe(
      map(() => {
        if (Math.random() > 0.5) throw new Error('Случайная ошибка');
        return 'Успех';
      }),
      catchError(err => {
        this.log(`⚠ CatchError: Поймана ошибка: ${err.message}`);
        return of('Восстановлено после ошибки');
      }),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.catchErrorResult = result;
        this.log(`✓ CatchError: Результат: ${result}`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 11. retry
  demoRetry(): void {
    this.activeDemo = 'retry';
    this.isLoading = true;
    this.retryResult = '';
    
    let attempts = 0;
    const sub = of(null).pipe(
      map(() => {
        attempts++;
        if (attempts < 3) throw new Error(`Попытка ${attempts} не удалась`);
        return `Успех на попытке ${attempts}`;
      }),
      retry(2),
      catchError(err => of(`Не удалось после ${attempts} попыток`)),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.retryResult = result;
        this.log(`✓ Retry: ${result}`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 12. finalize
  demoFinalize(): void {
    this.activeDemo = 'finalize';
    this.isLoading = true;
    this.finalizeResult = '';
    
    const sub = of('Данные').pipe(
      delay(500),
      finalize(() => {
        this.finalizeResult = 'Очистка завершена';
        this.log('✓ Finalize: Всегда выполняется (успех или ошибка)');
        this.isLoading = false;
      })
    ).subscribe({
      next: result => {
        this.finalizeResult = `Получено: ${result}`;
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 13. combineLatest
  demoCombineLatest(): void {
    this.activeDemo = 'combineLatest';
    this.isLoading = true;
    this.combineLatestResult = null;
    
    const heroes$ = this.demoService.getHeroes().pipe(
      map(heroes => heroes.slice(0, 3))
    );
    
    const messages$ = of(['Сообщение 1', 'Сообщение 2', 'Сообщение 3']);
    
    const sub = combineLatest([heroes$, messages$]).pipe(
      map(([heroes, messages]) => ({
        heroes: heroes.length,
        messages: messages.length
      })),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: data => {
        this.combineLatestResult = data;
        this.log(`✓ CombineLatest: ${data.heroes} героев, ${data.messages} сообщений`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 14. forkJoin
  demoForkJoin(): void {
    this.activeDemo = 'forkJoin';
    this.isLoading = true;
    this.forkJoinResult = null;
    
    const heroes$ = this.demoService.getHeroes();
    const topHeroes$ = heroes$.pipe(
      map(heroes => heroes.slice(0, 4))
    );
    
    const sub = forkJoin({
      total: heroes$.pipe(map(h => h.length)),
      top: topHeroes$.pipe(map(h => h.length))
    }).pipe(
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: data => {
        this.forkJoinResult = data;
        this.log(`✓ ForkJoin: ${data.total} всего героев, ${data.top} топ героев`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 15. zip
  demoZip(): void {
    this.activeDemo = 'zip';
    this.isLoading = true;
    this.zipResult = [];
    
    const numbers$ = of(1, 2, 3);
    const letters$ = of('A', 'B', 'C');
    
    const sub = zip(numbers$, letters$).pipe(
      map(([num, letter]) => `${num}${letter}`),
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: pair => {
        this.zipResult.push(pair);
        this.log(`✓ Zip: Сопоставлено ${pair}`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 16. merge
  demoMerge(): void {
    this.activeDemo = 'merge';
    this.isLoading = true;
    this.mergeResult = [];
    
    const source1$ = of({id: 1, name: 'Источник 1'} as Hero).pipe(delay(100));
    const source2$ = of({id: 2, name: 'Источник 2'} as Hero).pipe(delay(50));
    
    const sub = merge(source1$, source2$).pipe(
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: result => {
        this.mergeResult.push(result);
        this.log(`✓ Merge: Получено из ${result.name}`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 17. concat
  demoConcat(): void {
    this.activeDemo = 'concat';
    this.isLoading = true;
    this.concatResult = [];
    
    const first$ = this.demoService.getHeroes().pipe(
      map(heroes => heroes.slice(0, 2))
    );
    const second$ = this.demoService.getHeroes().pipe(
      map(heroes => heroes.slice(2, 4))
    );
    
    const sub = concat(first$, second$).pipe(
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: heroes => {
        this.concatResult.push(...heroes);
        this.log(`✓ Concat: Добавлено ${heroes.length} героев`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // 18. race
  demoRace(): void {
    this.activeDemo = 'race';
    this.isLoading = true;
    this.raceResult = null;
    
    const fast$ = of({id: 1, name: 'Быстрый источник'} as Hero).pipe(delay(50));
    const medium$ = of({id: 2, name: 'Средний источник'} as Hero).pipe(delay(200));
    const slow$ = of({id: 3, name: 'Медленный источник'} as Hero).pipe(delay(500));
    
    const sub = race(fast$, medium$, slow$).pipe(
      finalize(() => this.isLoading = false)
    ).subscribe({
      next: hero => {
        this.raceResult = hero;
        this.log(`✓ Race: Победитель: ${hero.name}`);
      }
    });
    
    this.subscriptions.add(sub);
  }

  // Вспомогательные методы
  private log(message: string): void {
    const timestamp = new Date().toLocaleTimeString();
    this.logs.push(`${timestamp}: ${message}`);
    // Ограничиваем количество логов
    if (this.logs.length > 20) {
      this.logs.shift();
    }
  }

  clearLogs(): void {
    this.logs = [];
  }

  clearAllResults(): void {
    // Сбрасываем все результаты
    this.mapResult = [];
    this.filterResult = [];
    this.switchMapResult = '';
    this.mergeMapResult = [];
    this.concatMapResult = [];
    this.exhaustMapResult = '';
    this.debounceTimeResult = [];
    this.throttleTimeResult = [];
    this.distinctUntilChangedResult = [];
    this.catchErrorResult = '';
    this.retryResult = '';
    this.finalizeResult = '';
    this.combineLatestResult = null;
    this.forkJoinResult = null;
    this.zipResult = [];
    this.mergeResult = [];
    this.concatResult = [];
    this.raceResult = null;
    this.activeDemo = null;
  }

  ngOnDestroy(): void {
    this.subscriptions.unsubscribe();
  }
}