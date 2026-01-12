import { Injectable } from '@angular/core';
import { HttpClient, HttpHeaders } from '@angular/common/http';
import { 
  Observable, of, Subject, BehaviorSubject, ReplaySubject, 
  combineLatest, forkJoin, zip, merge, concat, race, timer, from 
} from 'rxjs';
import { 
  map, filter, tap, 
  switchMap, mergeMap, concatMap, exhaustMap,
  debounceTime, throttleTime, distinctUntilChanged,
  catchError, retry, finalize,
  delay, shareReplay, take, reduce
} from 'rxjs/operators';
import { Hero } from './hero';
import { MessageService } from './message.service';

@Injectable({ providedIn: 'root' })
export class HeroService {
  private heroesUrl = 'api/heroes';
  
  // Subjects для демонстрации
  private heroCreatedSubject = new Subject<Hero>();
  private heroUpdatedSubject = new Subject<Hero>();
  private searchSubject = new BehaviorSubject<string>('');
  private actionsReplay = new ReplaySubject<string>(3); 
  
  // Observables для компонентов
  heroCreated$ = this.heroCreatedSubject.asObservable();
  heroUpdated$ = this.heroUpdatedSubject.asObservable();
  searchTerm$ = this.searchSubject.asObservable();
  actions$ = this.actionsReplay.asObservable();

  httpOptions = {
    headers: new HttpHeaders({ 'Content-Type': 'application/json' })
  };

  constructor(
    private http: HttpClient,
    private messageService: MessageService
  ) { }

  // Базовые методы
  
  // GET heroes from the server 
  getHeroes(): Observable<Hero[]> {
    return this.http.get<Hero[]>(this.heroesUrl).pipe(
      tap(_ => this.log('fetched heroes')),
      catchError(this.handleError<Hero[]>('getHeroes', []))
    );
  }

  // GET hero by id 
  getHero(id: number): Observable<Hero> {
    const url = `${this.heroesUrl}/${id}`;
    return this.http.get<Hero>(url).pipe(
      tap(_ => this.log(`fetched hero id=${id}`)),
      catchError(this.handleError<Hero>(`getHero id=${id}`))
    );
  }

  // POST: add a new hero 
  addHero(hero: Hero): Observable<Hero> {
    return this.http.post<Hero>(this.heroesUrl, hero, this.httpOptions).pipe(
      tap((newHero: Hero) => {
        this.log(`added hero w/ id=${newHero.id}`);
        this.heroCreatedSubject.next(newHero);
        this.actionsReplay.next(`Added hero: ${newHero.name}`);
      }),
      catchError(this.handleError<Hero>('addHero'))
    );
  }

  // DELETE: delete the hero 
  deleteHero(id: number): Observable<Hero> {
    const url = `${this.heroesUrl}/${id}`;
    return this.http.delete<Hero>(url, this.httpOptions).pipe(
      tap(_ => {
        this.log(`deleted hero id=${id}`);
        this.actionsReplay.next(`Deleted hero with id: ${id}`);
      }),
      catchError(this.handleError<Hero>('deleteHero'))
    );
  }

  // PUT: update the hero 
  updateHero(hero: Hero): Observable<any> {
    return this.http.put(this.heroesUrl, hero, this.httpOptions).pipe(
      tap(_ => {
        this.log(`updated hero id=${hero.id}`);
        this.heroUpdatedSubject.next(hero);
        this.actionsReplay.next(`Updated hero: ${hero.name}`);
      }),
      catchError(this.handleError<any>('updateHero'))
    );
  }

  // Search heroes 
  searchHeroes(term: string): Observable<Hero[]> {
    if (!term.trim()) {
      return of([]);
    }
    return this.http.get<Hero[]>(`${this.heroesUrl}/?name=${term}`).pipe(
      tap(x => x.length ?
        this.log(`found heroes matching "${term}"`) :
        this.log(`no heroes matching "${term}"`)),
      catchError(this.handleError<Hero[]>('searchHeroes', []))
    );
  }

  // Демонстрация всех методов RXJS

  // 1. map - преобразование данных
  getHeroNames(): Observable<string[]> {
    return this.getHeroes().pipe(
      map(heroes => heroes.map(hero => hero.name.toUpperCase())),
      tap(names => this.log(`Got ${names.length} hero names`))
    );
  }

  // 2. filter - фильтрация данных
  getStrongHeroes(minId: number = 15): Observable<Hero[]> {
    return this.getHeroes().pipe(
      map(heroes => heroes.filter(hero => hero.id >= minId)),
      tap(heroes => this.log(`Found ${heroes.length} strong heroes`))
    );
  }

  // 3. tap - side effects (уже используется во всех методах)

  // 4. switchMap - отмена предыдущего запроса при новом
  getHeroWithSwitchMap(id: number): Observable<Hero> {
    // Имитация нескольких источников данных
    const cache$ = of(null).pipe(
      delay(100),
      map(() => {
        this.log('Checking cache...');
        return null; // В cache ничего нет
      })
    );
    
    const api$ = this.getHero(id);
    
    return cache$.pipe(
      switchMap(() => {
        this.log('Cache miss, fetching from API');
        return api$;
      })
    );
  }

  // 5. mergeMap - параллельное выполнение
  getHeroesWithDetails(): Observable<any[]> {
    return this.getHeroes().pipe(
      mergeMap(heroes => 
        // Для каждого героя получаем детали параллельно
        merge(...heroes.map(hero => 
          this.getHeroDetails(hero.id).pipe(
            map(details => ({ ...hero, details }))
          )
        ))
      ),
      // Собираем обратно в массив
      reduce((acc: any[], value: any) => [...acc, value], [] as any[])
    );
  }

  // 6. concatMap - последовательное выполнение
  processHeroesSequentially(): Observable<string> {
    const heroes = [
      { id: 1, name: 'First' },
      { id: 2, name: 'Second' },
      { id: 3, name: 'Third' }
    ];
    
    return from(heroes).pipe(
      concatMap(hero => 
        this.simulateApiCall(hero).pipe(
          map(result => `Processed: ${result}`)
        )
      )
    );
  }

  // 7. exhaustMap - игнорирование новых запросов во время выполнения
  private saveInProgress = false;
  
  safeUpdateHero(hero: Hero): Observable<any> {
    const update$ = this.updateHero(hero).pipe(
      finalize(() => this.saveInProgress = false)
    );
    
    if (this.saveInProgress) {
      this.log('Save in progress, ignoring request');
      return of(null);
    }
    
    this.saveInProgress = true;
    return update$;
  }

  // 8. debounceTime - задержка перед выполнением
  getSearchResults(): Observable<Hero[]> {
    return this.searchTerm$.pipe(
      debounceTime(300), // Ждем 300ms после последнего ввода
      distinctUntilChanged(), // Только если изменилось
      filter(term => term.length > 2), // Только от 3 символов
      switchMap(term => this.searchHeroes(term)),
      shareReplay(1) // Кешируем результат
    );
  }

  updateSearchTerm(term: string): void {
    this.searchSubject.next(term);
  }

  // 9. throttleTime - ограничение частоты запросов
  getHeroesThrottled(): Observable<Hero[]> {
    return this.searchTerm$.pipe(
      throttleTime(1000), // Максимум 1 запрос в секунду
      switchMap(term => this.searchHeroes(term))
    );
  }

  // 10. distinctUntilChanged - только уникальные значения
  getUniqueHeroNames(): Observable<string[]> {
    return this.getHeroNames().pipe(
      map(names => [...new Set(names)]), // Уникальные имена
      distinctUntilChanged((prev, curr) => 
        JSON.stringify(prev) === JSON.stringify(curr)
      )
    );
  }

  // 12. retry - повтор при ошибке
  getHeroesWithRetry(attempts: number = 2): Observable<Hero[]> {
    return this.http.get<Hero[]>(this.heroesUrl).pipe(
      retry(attempts),
      tap(_ => this.log(`Success after retry`)),
      catchError(err => {
        this.log(`All ${attempts} attempts failed`);
        return of(this.getFallbackHeroes());
      })
    );
  }

  // 13. finalize - выполнение после завершения
  getHeroesWithCleanup(): Observable<Hero[]> {
    let isLoading = true;
    
    return this.getHeroes().pipe(
      finalize(() => {
        isLoading = false;
        this.log('Request completed, cleanup done');
      })
    );
  }

  // 14. combineLatest - комбинация нескольких потоков
  getDashboardData(): Observable<{ heroes: Hero[], messages: string[] }> {
    return combineLatest([
      this.getHeroes(),
      this.messageService.getMessages()
    ]).pipe(
      map(([heroes, messages]) => ({ heroes, messages })),
      tap(data => this.log(`Combined: ${data.heroes.length} heroes, ${data.messages.length} messages`))
    );
  }

  // 15. forkJoin - параллельное выполнение с ожиданием всех
  getInitialData(): Observable<{ heroes: Hero[], topHeroes: Hero[] }> {
    return forkJoin({
      heroes: this.getHeroes(),
      topHeroes: this.getHeroes().pipe(
        map(heroes => heroes.slice(0, 4))
      )
    }).pipe(
      tap(data => this.log(`ForkJoin complete: ${data.heroes.length} total, ${data.topHeroes.length} top`))
    );
  }

  // 16. zip - попарное комбинирование
  getHeroPairs(): Observable<[Hero, Hero][]> {
    return zip(
      this.getHeroes().pipe(map(heroes => heroes.slice(0, 3))),
      this.getHeroes().pipe(map(heroes => heroes.slice(3, 6)))
    ).pipe(
      map(([firstGroup, secondGroup]) => 
        firstGroup.map((hero, i) => [hero, secondGroup[i]] as [Hero, Hero])
      ),
      tap(pairs => this.log(`Created ${pairs.length} hero pairs`))
    );
  }

  // 17. merge - объединение потоков
  getHeroUpdates(): Observable<Hero> {
    return merge(
      this.heroCreated$,
      this.heroUpdated$
    ).pipe(
      tap(hero => this.log(`Hero update received: ${hero.name}`))
    );
  }

  // 18. concat - последовательное объединение
  getHeroesInSequence(): Observable<Hero[]> {
    const firstBatch$ = this.getHeroes().pipe(
      map(heroes => heroes.slice(0, 3))
    );
    
    const secondBatch$ = this.getHeroes().pipe(
      map(heroes => heroes.slice(3, 6))
    );
    
    return concat(firstBatch$, secondBatch$).pipe(
      reduce((acc: Hero[], batch: Hero[]) => [...acc, ...batch], [] as Hero[])
    );
  }

  // 19. race - первый ответ wins
  getHeroFromFastestSource(id: number): Observable<Hero> {
    const fastSource$ = timer(50).pipe(
      switchMap(() => this.getMockHero(id, 'Fast Cache'))
    );
    
    const mediumSource$ = timer(200).pipe(
      switchMap(() => this.getMockHero(id, 'API'))
    );
    
    const slowSource$ = timer(500).pipe(
      switchMap(() => this.getHero(id))
    );
    
    return race(fastSource$, mediumSource$, slowSource$).pipe(
      tap(hero => this.log(`Got hero from: ${(hero as any).source || 'database'}`))
    );
  }

  // Вспомогательные методы
  
  private getHeroDetails(id: number): Observable<{ power: string }> {
    return of({ power: 'Super Strength' }).pipe(delay(100));
  }

  private simulateApiCall(hero: any): Observable<string> {
    return of(`Completed: ${hero.name}`).pipe(
      delay(500 + Math.random() * 1000)
    );
  }

  private getFallbackHeroes(): Hero[] {
    return [
      { id: 99, name: 'Fallback Hero 1' },
      { id: 100, name: 'Fallback Hero 2' }
    ];
  }

  private getMockHero(id: number, source: string): Observable<Hero> {
    return of({
      id,
      name: `Mock Hero from ${source}`,
      source // поле для демонстрации
    } as Hero);
  }

  private handleError<T>(operation = 'operation', result?: T) {
    return (error: any): Observable<T> => {
      console.error(error);
      this.log(`${operation} failed: ${error.message}`);
      return of(result as T);
    };
  }

  private log(message: string) {
    this.messageService.add(`HeroService: ${message}`);
  }
}