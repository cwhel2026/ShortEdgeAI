import {test,expect} from '@playwright/test';
for(const viewport of [{width:390,height:844},{width:1440,height:900}]){
test('terminal navigation '+viewport.width,async({page})=>{
 await page.setViewportSize(viewport);
 await page.route('**/backend/**',async route=>{
 const path=new URL(route.request().url()).pathname;
 const data=path.endsWith('/leaderboard')?{strategies:[]}:path.endsWith('/equity')?{accounts:[]}:path.endsWith('/batches')?{runs:[]}:path.endsWith('/trades')?{trades:[],total:0}:{status:'fresh',events_processed:42};
 await route.fulfill({json:data});
 });
 await page.goto('/');
 await page.getByPlaceholder('Dashboard access token').fill('test');
 await page.getByRole('button',{name:'Unlock terminal'}).click();
 await expect(page.getByRole('heading',{name:'Overview'})).toBeVisible();
 await page.getByRole('button',{name:'Trade Journal',exact:true}).click();
 await expect(page.getByText('0 matching trades')).toBeVisible();
 expect(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth)).toBeTruthy();
 await page.getByRole('button',{name:'Lock',exact:true}).click();
 await expect(page.getByPlaceholder('Dashboard access token')).toBeVisible();
});
}
