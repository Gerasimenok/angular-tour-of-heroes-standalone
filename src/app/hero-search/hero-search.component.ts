import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { RouterModule } from '@angular/router';
import { 
  Observable, Subject, merge, concat, race, timer, of, from 
} from 'rxjs';
import { 
  debounceTime, distinctUntilChanged, throttleTime,
  switchMap, map, filter, tap,
  catchError, finalize, reduce
} from 'rxjs/operators';
import { Hero } from '../hero';
import { HeroService } from '../hero.service';

@Component({
  selector: 'app-hero-search',
  standalone: true,
  imports: [CommonModule, FormsModule, RouterModule],
  templateUrl: './hero-search.component.html',
  styleUrls: ['./hero-search.component.css']
})
export class HeroSearchComponent implements OnInit {
  heroes$!: Observable<Hero[]>;
  searchResults$!: Observable<Hero[]>;
  isLoading = false;
  searchError: string | null = null;

  // Subjects для разных типов поиска
  private instantSearchTerms = new Subject<string>();
  private throttledSearchTerms = new Subject<string>();
  private debouncedSearchTerms = new Subject<string>();

  constructor(private heroService: HeroService) {}

  ngOnInit(): void {
    // Демонстрация разных подходов к поиску
    
    // 1. Instant search (без задержки)
    const instantSearch$ = this.instantSearchTerms.pipe(
      filter(term => term.length > 0),
      switchMap(term => 
        this.heroService.searchHeroes(term).pipe(
          catchError(error => {
            console.error('Search error:', error);
            return of([]);
          })
        )
      )
    );

    // 2. Throttled search (максимум 1 запрос в секунду)
    const throttledSearch$ = this.throttledSearchTerms.pipe(
      throttleTime(1000),
      filter(term => term.length > 0),
      switchMap(term => 
        this.heroService.searchHeroes(term).pipe(
          tap(() => console.log('Throttled search executed'))
        )
      )
    );

    // 3. Debounced search (после остановки ввода)
    const debouncedSearch$ = this.debouncedSearchTerms.pipe(
      debounceTime(300),
      distinctUntilChanged(),
      filter(term => term.length > 2),
      switchMap(term => 
        this.heroService.searchHeroes(term).pipe(
          tap(() => console.log('Debounced search executed'))
        )
      )
    );

    // 4. Race - используем самый быстрый источник
    this.searchResults$ = race(
      instantSearch$,
      throttledSearch$,
      debouncedSearch$
    ).pipe(
      tap({
        next: () => {
          this.isLoading = false;
          this.searchError = null;
        },
        error: (err) => {
          this.isLoading = false;
          this.searchError = 'Search failed';
        }
      }),
      finalize(() => {
        console.log('Search completed');
      })
    );

    // Основной поиск для компонента
    this.heroes$ = this.debouncedSearchTerms.pipe(
      debounceTime(300),
      distinctUntilChanged(),
      filter(term => term.length > 2),
      tap(() => {
        this.isLoading = true;
        this.searchError = null;
      }),
      switchMap(term => 
        this.heroService.searchHeroes(term).pipe(
          catchError(error => {
            this.searchError = 'Failed to search heroes';
            return of([]);
          })
        )
      ),
      tap(() => {
        this.isLoading = false;
      }),
      finalize(() => {
        console.log('Search stream completed');
      })
    );
  }

  // Метод search для шаблона
  search(term: string): void {
    this.debouncedSearchTerms.next(term);
  }

  // Триггеры для разных типов поиска
  searchInstant(term: string): void {
    this.instantSearchTerms.next(term);
  }

  searchThrottled(term: string): void {
    this.throttledSearchTerms.next(term);
  }

  searchDebounced(term: string): void {
    this.debouncedSearchTerms.next(term);
  }

  // Демонстрация merge - объединение потоков
  searchAllMethods(term: string): void {
    this.instantSearchTerms.next(term);
    this.throttledSearchTerms.next(term);
    this.debouncedSearchTerms.next(term);
  }
}