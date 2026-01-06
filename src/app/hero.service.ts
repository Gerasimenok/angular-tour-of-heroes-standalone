import { Injectable } from '@angular/core';
import { HttpClient, HttpHeaders } from '@angular/common/http';
import { Observable, of } from 'rxjs';
import { catchError, map, tap } from 'rxjs/operators';
import { Hero } from './hero';
import { MessageService } from './message.service';

@Injectable({ providedIn: 'root' })
export class HeroService {
  private heroesUrl = 'api/heroes';
  
  private mockHeroes: Hero[] = [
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

  httpOptions = {
    headers: new HttpHeaders({ 'Content-Type': 'application/json' })
  };

  constructor(
    private http: HttpClient,
    private messageService: MessageService
  ) { }

  getHeroes(): Observable<Hero[]> {
    // Временно используем мок-данные
    return of(this.mockHeroes).pipe(
      tap(_ => this.log('fetched heroes'))
    );
  }

  getHero(id: number): Observable<Hero> {
    const hero = this.mockHeroes.find(h => h.id === id);
    return of(hero!).pipe(
      tap(_ => this.log(`fetched hero id=${id}`))
    );
  }

  addHero(hero: Hero): Observable<Hero> {
    const newHero = { ...hero, id: this.mockHeroes.length + 11 };
    this.mockHeroes.push(newHero);
    return of(newHero).pipe(
      tap((newHero: Hero) => this.log(`added hero w/ id=${newHero.id}`))
    );
  }

  deleteHero(id: number): Observable<Hero> {
    const index = this.mockHeroes.findIndex(h => h.id === id);
    const deletedHero = this.mockHeroes[index];
    this.mockHeroes.splice(index, 1);
    return of(deletedHero).pipe(
      tap(_ => this.log(`deleted hero id=${id}`))
    );
  }

  updateHero(hero: Hero): Observable<any> {
    const index = this.mockHeroes.findIndex(h => h.id === hero.id);
    if (index !== -1) {
      this.mockHeroes[index] = hero;
    }
    return of({}).pipe(
      tap(_ => this.log(`updated hero id=${hero.id}`))
    );
  }

  searchHeroes(term: string): Observable<Hero[]> {
    if (!term.trim()) {
      return of([]);
    }
    
    const filtered = this.mockHeroes.filter(h => 
      h.name.toLowerCase().includes(term.toLowerCase())
    );
    return of(filtered).pipe(
      tap(x => x.length ?
         this.log(`found heroes matching "${term}"`) :
         this.log(`no heroes matching "${term}"`))
    );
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